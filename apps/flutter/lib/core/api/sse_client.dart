import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;

/// The four lifecycle states of an [SseClient] connection.
enum SseConnectionState {
  /// Initial HTTP request is in-flight.
  connecting,

  /// HTTP 200 received; body subscription is active.
  connected,

  /// Connection dropped; a backoff delay is in progress before the next attempt.
  reconnecting,

  /// [SseClient.dispose] has been called; no further connections will be made.
  closed,
}

class SseEvent {
  const SseEvent({required this.event, required this.data, this.id});

  final String event;
  final String data;
  final String? id;
}

/// Thrown into [SseClient.events] when the server returns a non-2xx status or
/// a heartbeat timeout elapses without a byte being received.
class SseConnectionException implements Exception {
  const SseConnectionException(this.message);

  final String message;

  @override
  String toString() => 'SseConnectionException: $message';
}

/// Owns the HTTP connection, body subscription, heartbeat timer, and
/// reconnect timer for an SSE stream. The owner must call [dispose] from its
/// widget's dispose method.
class SseClient {
  SseClient({
    required this.uri,
    http.Client? client,
    this.initialReconnectDelay = const Duration(seconds: 1),
    this.maxReconnectDelay = const Duration(seconds: 30),
    this.heartbeatTimeout,
  }) : _httpClient = client ?? http.Client() {
    _initEvents();
    _connect();
  }

  final Uri uri;
  final Duration initialReconnectDelay;
  final Duration maxReconnectDelay;
  final Duration? heartbeatTimeout;
  final http.Client _httpClient;

  late final StreamController<SseEvent> _events;
  final StreamController<SseConnectionState> _stateController =
      StreamController<SseConnectionState>.broadcast();

  void _initEvents() {
    _events = StreamController<SseEvent>(
      onCancel: () => unawaited(dispose()),
    );
  }

  StreamSubscription<SseEvent>? _bodySubscription;
  Timer? _reconnectTimer;
  Timer? _heartbeatTimer;
  int _reconnectAttempt = 0;
  String? _lastEventId;
  bool _disposed = false;

  SseConnectionState _state = SseConnectionState.connecting;

  /// Broadcast stream of parsed SSE events.
  Stream<SseEvent> get events => _events.stream;

  /// Broadcast stream of connection lifecycle state changes.
  Stream<SseConnectionState> get connectionState => _stateController.stream;

  /// The last event id received from the server, used for reconnect resumption.
  String? get lastEventId => _lastEventId;

  /// Whether [dispose] has been called.
  bool get isDisposed => _disposed;

  void _setState(SseConnectionState next) {
    if (_disposed && next != SseConnectionState.closed) return;
    if (_state == next) return;
    _state = next;
    if (!_stateController.isClosed) _stateController.add(next);
  }

  void _connect() {
    if (_disposed || _reconnectTimer != null) return;
    _setState(SseConnectionState.connecting);
    unawaited(_openConnection());
  }

  Future<void> _openConnection() async {
    try {
      if (_disposed) return;
      final request = http.Request('GET', uri)
        ..headers['Accept'] = 'text/event-stream'
        ..headers['Cache-Control'] = 'no-cache';
      if (_lastEventId != null) {
        request.headers['Last-Event-ID'] = _lastEventId!;
      }

      final response = await _httpClient.send(request);

      if (_disposed) {
        await response.stream.drain<void>();
        return;
      }

      if (response.statusCode < 200 || response.statusCode >= 300) {
        await response.stream.drain<void>();
        throw SseConnectionException(
          'SSE request failed with HTTP ${response.statusCode}.',
        );
      }

      _reconnectAttempt = 0;
      _setState(SseConnectionState.connected);
      _resetHeartbeat();

      _bodySubscription = _parse(response.stream).listen(
        _onEvent,
        onError: _onConnectionFailure,
        onDone: _onConnectionClosed,
        cancelOnError: true,
      );
    } catch (error, stackTrace) {
      _onConnectionFailure(error, stackTrace);
    }
  }

  void _resetHeartbeat() {
    _heartbeatTimer?.cancel();
    final timeout = heartbeatTimeout;
    if (timeout == null) return;
    _heartbeatTimer = Timer(timeout, () {
      if (_disposed) return;
      _heartbeatTimer = null;
      _onConnectionFailure(
        const SseConnectionException('Heartbeat timeout: no data received.'),
        StackTrace.current,
      );
    });
  }

  void _cancelHeartbeat() {
    _heartbeatTimer?.cancel();
    _heartbeatTimer = null;
  }

  Stream<SseEvent> _parse(Stream<List<int>> bytes) async* {
    String? eventName;
    String? eventId;
    final data = <String>[];
    final pending = <SseEvent>[];

    void dispatch() {
      if (data.isEmpty) return;
      final event = SseEvent(
        event: eventName?.isNotEmpty == true ? eventName! : 'message',
        data: data.join('\n'),
        id: eventId,
      );
      eventName = null;
      eventId = null;
      data.clear();
      pending.add(event);
    }

    await for (final line
        in utf8.decoder.bind(bytes).transform(const LineSplitter())) {
      _resetHeartbeat();
      if (line.isEmpty) {
        dispatch();
        while (pending.isNotEmpty) yield pending.removeAt(0);
        continue;
      }
      if (line.startsWith(':')) continue;
      final separator = line.indexOf(':');
      final field = separator < 0 ? line : line.substring(0, separator);
      var value = separator < 0 ? '' : line.substring(separator + 1);
      if (value.startsWith(' ')) value = value.substring(1);
      switch (field) {
        case 'event':
          eventName = value;
        case 'data':
          data.add(value);
        case 'id':
          if (!value.contains('\u0000')) eventId = value;
      }
    }
  }

  void _onEvent(SseEvent event) {
    if (_disposed) return;
    if (event.id != null && event.id!.isNotEmpty) _lastEventId = event.id;
    if (!_events.isClosed) _events.add(event);
  }

  void _onConnectionClosed() {
    _cancelHeartbeat();
    _bodySubscription = null;
    if (!_disposed) _scheduleReconnect();
  }

  void _onConnectionFailure(Object error, [StackTrace? stackTrace]) {
    _cancelHeartbeat();
    if (_disposed) return;
    _bodySubscription = null;
    if (!_events.isClosed) _events.addError(error, stackTrace ?? StackTrace.current);
    _scheduleReconnect();
  }

  void _scheduleReconnect() {
    if (_disposed || _reconnectTimer != null) return;
    _setState(SseConnectionState.reconnecting);
    final exponent = _reconnectAttempt.clamp(0, 30).toInt();
    final delay = Duration(
      microseconds: (initialReconnectDelay.inMicroseconds * (1 << exponent))
          .clamp(0, maxReconnectDelay.inMicroseconds)
          .toInt(),
    );
    _reconnectAttempt++;
    _reconnectTimer = Timer(delay, () {
      _reconnectTimer = null;
      if (!_disposed) _connect();
    });
  }

  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _cancelHeartbeat();
    _reconnectTimer?.cancel();
    _reconnectTimer = null;
    await _bodySubscription?.cancel();
    _bodySubscription = null;
    _setState(SseConnectionState.closed);
    _httpClient.close();
    await _events.close();
    await _stateController.close();
  }
}
