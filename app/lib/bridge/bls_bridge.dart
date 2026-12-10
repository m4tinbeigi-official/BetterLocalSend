import 'dart:convert';
import 'dart:ffi';
import 'dart:io';
import 'package:ffi/ffi.dart';

typedef _StringNative = Pointer<Utf8> Function();
typedef _StringDart = Pointer<Utf8> Function();
typedef _FreeNative = Void Function(Pointer<Utf8>);
typedef _FreeDart = void Function(Pointer<Utf8>);
typedef _SendNative = Pointer<Utf8> Function(Pointer<Utf8>, Pointer<Utf8>, Uint32);
typedef _SendDart = Pointer<Utf8> Function(Pointer<Utf8>, Pointer<Utf8>, int);
typedef _Start3Native = Int32 Function(Pointer<Utf8>, Pointer<Utf8>, Pointer<Utf8>);
typedef _Start3Dart = int Function(Pointer<Utf8>, Pointer<Utf8>, Pointer<Utf8>);
typedef _StartJobNative = Uint64 Function(
    Pointer<Utf8>, Pointer<Utf8>, Pointer<Utf8>, Uint32);
typedef _StartJobDart = int Function(
    Pointer<Utf8>, Pointer<Utf8>, Pointer<Utf8>, int);
typedef _JobCmdNative = Int32 Function(Uint64);
typedef _JobCmdDart = int Function(int);
typedef _JobStatusNative = Pointer<Utf8> Function(Uint64);
typedef _JobStatusDart = Pointer<Utf8> Function(int);
typedef _PingNative = Pointer<Utf8> Function(Pointer<Utf8>);
typedef _PingDart = Pointer<Utf8> Function(Pointer<Utf8>);
typedef _ClipNative = Pointer<Utf8> Function(Pointer<Utf8>, Pointer<Utf8>, Pointer<Utf8>);
typedef _ClipDart = Pointer<Utf8> Function(Pointer<Utf8>, Pointer<Utf8>, Pointer<Utf8>);
typedef _DiscStartNative = Int32 Function(Pointer<Utf8>, Uint16);
typedef _DiscStartDart = int Function(Pointer<Utf8>, int);
typedef _StartJobExNative = Uint64 Function(Pointer<Utf8>, Pointer<Utf8>,
    Pointer<Utf8>, Pointer<Utf8>, Uint32, Int32, Uint32);
typedef _StartJobExDart = int Function(Pointer<Utf8>, Pointer<Utf8>,
    Pointer<Utf8>, Pointer<Utf8>, int, int, int);
typedef _PolicyNative = Int32 Function(Int32, Int32, Pointer<Utf8>);
typedef _PolicyDart = int Function(int, int, Pointer<Utf8>);
typedef _RespondNative = Int32 Function(Pointer<Utf8>, Int32);
typedef _RespondDart = int Function(Pointer<Utf8>, int);
typedef _FastScanNative = Pointer<Utf8> Function(Uint16);
typedef _FastScanDart = Pointer<Utf8> Function(int);
typedef _SetQrFilesNative = Int32 Function(Pointer<Utf8>);
typedef _SetQrFilesDart = int Function(Pointer<Utf8>);
typedef _QrEncodeNative = Pointer<Utf8> Function(Pointer<Utf8>, Uint32);
typedef _QrEncodeDart = Pointer<Utf8> Function(Pointer<Utf8>, int);
typedef _QrIngestNative = Pointer<Utf8> Function(Pointer<Utf8>, Pointer<Utf8>);
typedef _QrIngestDart = Pointer<Utf8> Function(Pointer<Utf8>, Pointer<Utf8>);

class NetworkHealth {
  NetworkHealth({
    required this.vpnDetected,
    required this.vpnInterfaces,
    required this.lanIps,
    this.warningMessage,
  });

  final bool vpnDetected;
  final List<String> vpnInterfaces;
  final List<String> lanIps;
  final String? warningMessage;

  factory NetworkHealth.fromJson(Map<String, dynamic> json) {
    return NetworkHealth(
      vpnDetected: json['vpn_detected'] == true,
      vpnInterfaces: List<String>.from(json['vpn_interfaces'] ?? const []),
      lanIps: List<String>.from(json['lan_ips'] ?? const []),
      warningMessage: json['warning_message'] as String?,
    );
  }
}

class BlsEngineBridge {
  BlsEngineBridge._(this._lib);

  final DynamicLibrary? _lib;

  static BlsEngineBridge tryOpen() {
    try {
      final lib = _openLib();
      return BlsEngineBridge._(lib);
    } catch (_) {
      return BlsEngineBridge._(null);
    }
  }

  bool get isLoaded => _lib != null;

  static DynamicLibrary _openLib() {
    if (Platform.isIOS) {
      try {
        return DynamicLibrary.process();
      } catch (_) {
        return DynamicLibrary.open('bls_ffi.framework/bls_ffi');
      }
    }
    if (Platform.isMacOS) {
      try {
        return DynamicLibrary.open('libbls_ffi.dylib');
      } catch (_) {
        final exeDir = File(Platform.resolvedExecutable).parent.parent;
        return DynamicLibrary.open('${exeDir.path}/Frameworks/libbls_ffi.dylib');
      }
    }
    if (Platform.isWindows) {
      try {
        return DynamicLibrary.open('bls_ffi.dll');
      } catch (_) {
        final exeDir = File(Platform.resolvedExecutable).parent;
        return DynamicLibrary.open('${exeDir.path}\\bls_ffi.dll');
      }
    }
    if (Platform.isAndroid) {
      return DynamicLibrary.open('libbls_ffi.so');
    }
    if (Platform.isLinux) {
      try {
        return DynamicLibrary.open('libbls_ffi.so');
      } catch (_) {
        final exeDir = File(Platform.resolvedExecutable).parent;
        return DynamicLibrary.open('${exeDir.path}/lib/libbls_ffi.so');
      }
    }
    return DynamicLibrary.process();
  }

  String engineVersion() {
    final lib = _lib;
    if (lib == null) return '0.2.0-ui-only';
    final fn = lib.lookupFunction<_StringNative, _StringDart>('bls_engine_version');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final ptr = fn();
    final str = ptr.toDartString();
    free(ptr);
    return str;
  }

  NetworkHealth networkHealth() {
    final lib = _lib;
    if (lib == null) {
      return NetworkHealth(
        vpnDetected: false,
        vpnInterfaces: const [],
        lanIps: const [],
        warningMessage: 'Rust FFI library not loaded.',
      );
    }
    final fn = lib.lookupFunction<_StringNative, _StringDart>('bls_network_health_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final ptr = fn();
    final raw = ptr.toDartString();
    free(ptr);
    return NetworkHealth.fromJson(jsonDecode(raw) as Map<String, dynamic>);
  }

  int startReceiver(String bindAddr, String receiveDir, String alias) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_Start3Native, _Start3Dart>('bls_start_receiver_detached');
    final a = bindAddr.toNativeUtf8();
    final b = receiveDir.toNativeUtf8();
    final c = alias.toNativeUtf8();
    try {
      return fn(a, b, c);
    } finally {
      calloc.free(a);
      calloc.free(b);
      calloc.free(c);
    }
  }

  int startWebShare(String bindAddr, String sharedDir, String receiveDir) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_Start3Native, _Start3Dart>('bls_start_web_share_detached');
    final a = bindAddr.toNativeUtf8();
    final b = sharedDir.toNativeUtf8();
    final c = receiveDir.toNativeUtf8();
    try {
      return fn(a, b, c);
    } finally {
      calloc.free(a);
      calloc.free(b);
      calloc.free(c);
    }
  }

  String sendPathBlocking(String addr, String path, {int streams = 12}) {
    final lib = _lib;
    if (lib == null) {
      return jsonEncode({'ok': false, 'error': 'Rust FFI library not loaded'});
    }
    final fn = lib.lookupFunction<_SendNative, _SendDart>('bls_send_path_blocking');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final addrPtr = addr.toNativeUtf8();
    final pathPtr = path.toNativeUtf8();
    try {
      final resPtr = fn(addrPtr, pathPtr, streams);
      final json = resPtr.toDartString();
      free(resPtr);
      return json;
    } finally {
      calloc.free(addrPtr);
      calloc.free(pathPtr);
    }
  }

  int startSendJob(String addr, String path,
      {String alias = 'BetterLocalSend', int streams = 12}) {
    final lib = _lib;
    if (lib == null) return 0;
    final fn = lib.lookupFunction<_StartJobNative, _StartJobDart>('bls_start_send_job');
    final addrPtr = addr.toNativeUtf8();
    final pathPtr = path.toNativeUtf8();
    final aliasPtr = alias.toNativeUtf8();
    try {
      return fn(addrPtr, pathPtr, aliasPtr, streams);
    } finally {
      calloc.free(addrPtr);
      calloc.free(pathPtr);
      calloc.free(aliasPtr);
    }
  }

  int pauseJob(int jobId) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_JobCmdNative, _JobCmdDart>('bls_pause_job');
    return fn(jobId);
  }

  int cancelJob(int jobId) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_JobCmdNative, _JobCmdDart>('bls_cancel_job');
    return fn(jobId);
  }

  Map<String, dynamic> jobStatus(int jobId) {
    final lib = _lib;
    if (lib == null) {
      return {'state': 'error', 'ok': false, 'error': 'Rust FFI library not loaded'};
    }
    final fn = lib.lookupFunction<_JobStatusNative, _JobStatusDart>('bls_job_status_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final ptr = fn(jobId);
    final raw = ptr.toDartString();
    free(ptr);
    return jsonDecode(raw) as Map<String, dynamic>;
  }

  Map<String, dynamic> pingPeer(String addr) {
    final lib = _lib;
    if (lib == null) {
      return {'ok': false, 'error': 'Rust FFI library not loaded'};
    }
    final fn = lib.lookupFunction<_PingNative, _PingDart>('bls_ping_peer_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final addrPtr = addr.toNativeUtf8();
    try {
      final ptr = fn(addrPtr);
      final raw = ptr.toDartString();
      free(ptr);
      return jsonDecode(raw) as Map<String, dynamic>;
    } finally {
      calloc.free(addrPtr);
    }
  }

  Map<String, dynamic> syncClipboard(String addr, String text, String alias) {
    final lib = _lib;
    if (lib == null) {
      return {'ok': false, 'error': 'Rust FFI library not loaded'};
    }
    final fn = lib.lookupFunction<_ClipNative, _ClipDart>('bls_sync_clipboard_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final a = addr.toNativeUtf8();
    final t = text.toNativeUtf8();
    final al = alias.toNativeUtf8();
    try {
      final ptr = fn(a, t, al);
      final raw = ptr.toDartString();
      free(ptr);
      return jsonDecode(raw) as Map<String, dynamic>;
    } finally {
      calloc.free(a);
      calloc.free(t);
      calloc.free(al);
    }
  }

  int startDiscovery(String alias, {int port = 53318}) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_DiscStartNative, _DiscStartDart>('bls_start_discovery_detached');
    final a = alias.toNativeUtf8();
    try {
      return fn(a, port);
    } finally {
      calloc.free(a);
    }
  }

  int startSendJobEx(
    String addr,
    String path, {
    String alias = 'BetterLocalSend',
    String pin = '',
    int streams = 12,
    bool useCompression = true,
    int chunkMb = 4,
  }) {
    final lib = _lib;
    if (lib == null) return 0;
    final fn = lib.lookupFunction<_StartJobExNative, _StartJobExDart>('bls_start_send_job_ex');
    final addrPtr = addr.toNativeUtf8();
    final pathPtr = path.toNativeUtf8();
    final aliasPtr = alias.toNativeUtf8();
    final pinPtr = pin.toNativeUtf8();
    try {
      return fn(addrPtr, pathPtr, aliasPtr, pinPtr, streams,
          useCompression ? 1 : 0, chunkMb);
    } finally {
      calloc.free(addrPtr);
      calloc.free(pathPtr);
      calloc.free(aliasPtr);
      calloc.free(pinPtr);
    }
  }

  int setReceiverPolicy({
    required bool quickSave,
    required int conflictMode,
    String pin = '',
  }) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_PolicyNative, _PolicyDart>('bls_set_receiver_policy');
    final pinPtr = pin.toNativeUtf8();
    try {
      return fn(quickSave ? 1 : 0, conflictMode, pinPtr);
    } finally {
      calloc.free(pinPtr);
    }
  }

  List<Map<String, dynamic>> pendingIncoming() {
    final lib = _lib;
    if (lib == null) return const [];
    final fn = lib.lookupFunction<_StringNative, _StringDart>('bls_pending_incoming_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final ptr = fn();
    final raw = ptr.toDartString();
    free(ptr);
    final decoded = jsonDecode(raw);
    if (decoded is List) {
      return decoded.cast<Map<String, dynamic>>();
    }
    return const [];
  }

  int respondIncoming(String sessionId, bool accept) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_RespondNative, _RespondDart>('bls_respond_incoming');
    final sidPtr = sessionId.toNativeUtf8();
    try {
      return fn(sidPtr, accept ? 1 : 0);
    } finally {
      calloc.free(sidPtr);
    }
  }

  Map<String, dynamic> qrMatrix(String text) {
    final lib = _lib;
    if (lib == null) return {'size': 0, 'modules': const []};
    final fn = lib.lookupFunction<_PingNative, _PingDart>('bls_qr_matrix_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final tPtr = text.toNativeUtf8();
    try {
      final ptr = fn(tPtr);
      final raw = ptr.toDartString();
      free(ptr);
      return jsonDecode(raw) as Map<String, dynamic>;
    } finally {
      calloc.free(tPtr);
    }
  }

  int setQrShareFiles(List<String> paths) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_SetQrFilesNative, _SetQrFilesDart>('bls_set_qr_share_files');
    final p = jsonEncode(paths).toNativeUtf8();
    try {
      return fn(p);
    } finally {
      calloc.free(p);
    }
  }

  List<Map<String, dynamic>> qrRequests() {
    final lib = _lib;
    if (lib == null) return const [];
    final fn = lib.lookupFunction<_StringNative, _StringDart>('bls_qr_requests_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final ptr = fn();
    final raw = ptr.toDartString();
    free(ptr);
    final decoded = jsonDecode(raw);
    if (decoded is List) {
      return decoded.cast<Map<String, dynamic>>();
    }
    return const [];
  }

  int respondQrClient(String clientId, bool approve) {
    final lib = _lib;
    if (lib == null) return -1;
    final fn = lib.lookupFunction<_RespondNative, _RespondDart>('bls_respond_qr_client');
    final cidPtr = clientId.toNativeUtf8();
    try {
      return fn(cidPtr, approve ? 1 : 0);
    } finally {
      calloc.free(cidPtr);
    }
  }

  Map<String, dynamic> qrStreamEncodeFile(String path, {int chunkBytes = 420}) {
    final lib = _lib;
    if (lib == null) {
      return {'ok': false, 'error': 'Rust FFI library not loaded'};
    }
    final fn = lib.lookupFunction<_QrEncodeNative, _QrEncodeDart>('bls_qr_stream_encode_file_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final pPtr = path.toNativeUtf8();
    try {
      final ptr = fn(pPtr, chunkBytes);
      final raw = ptr.toDartString();
      free(ptr);
      return jsonDecode(raw) as Map<String, dynamic>;
    } finally {
      calloc.free(pPtr);
    }
  }

  Map<String, dynamic> qrStreamIngest(String frame, String receiveDir) {
    final lib = _lib;
    if (lib == null) {
      return {'ok': false, 'error': 'Rust FFI library not loaded'};
    }
    final fn = lib.lookupFunction<_QrIngestNative, _QrIngestDart>('bls_qr_stream_ingest_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final fPtr = frame.toNativeUtf8();
    final dPtr = receiveDir.toNativeUtf8();
    try {
      final ptr = fn(fPtr, dPtr);
      final raw = ptr.toDartString();
      free(ptr);
      return jsonDecode(raw) as Map<String, dynamic>;
    } finally {
      calloc.free(fPtr);
      calloc.free(dPtr);
    }
  }

  List<Map<String, dynamic>> fastScanLan({int port = 53318}) {
    final lib = _lib;
    if (lib == null) return const [];
    final fn = lib.lookupFunction<_FastScanNative, _FastScanDart>('bls_fast_scan_lan_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final ptr = fn(port);
    final raw = ptr.toDartString();
    free(ptr);
    final decoded = jsonDecode(raw);
    if (decoded is List) {
      return decoded.cast<Map<String, dynamic>>();
    }
    return const [];
  }

  List<Map<String, dynamic>> discoveredPeers() {
    final lib = _lib;
    if (lib == null) return const [];
    final fn = lib.lookupFunction<_StringNative, _StringDart>('bls_discovered_peers_json');
    final free = lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final ptr = fn();
    final raw = ptr.toDartString();
    free(ptr);
    final decoded = jsonDecode(raw);
    if (decoded is List) {
      return decoded.cast<Map<String, dynamic>>();
    }
    return const [];
  }
}
