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
    if (Platform.isMacOS) {
      try {
        return DynamicLibrary.open('libbls_ffi.dylib');
      } catch (_) {
        final exeDir = File(Platform.resolvedExecutable).parent.parent;
        return DynamicLibrary.open('${exeDir.path}/Frameworks/libbls_ffi.dylib');
      }
    }
    if (Platform.isWindows) return DynamicLibrary.open('bls_ffi.dll');
    if (Platform.isAndroid || Platform.isLinux) {
      return DynamicLibrary.open('libbls_ffi.so');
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
}
