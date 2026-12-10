import 'dart:ffi';
import 'dart:io';
import 'package:ffi/ffi.dart';

typedef _VersionNative = Pointer<Utf8> Function();
typedef _VersionDart = Pointer<Utf8> Function();
typedef _FreeNative = Void Function(Pointer<Utf8>);
typedef _FreeDart = void Function(Pointer<Utf8>);
typedef _SendNative = Pointer<Utf8> Function(Pointer<Utf8>, Pointer<Utf8>, Uint32);
typedef _SendDart = Pointer<Utf8> Function(Pointer<Utf8>, Pointer<Utf8>, int);

class BlsEngineBridge {
  BlsEngineBridge() : _lib = _openLib();

  final DynamicLibrary _lib;

  static DynamicLibrary _openLib() {
    if (Platform.isMacOS) return DynamicLibrary.open('libbls_ffi.dylib');
    if (Platform.isWindows) return DynamicLibrary.open('bls_ffi.dll');
    if (Platform.isAndroid || Platform.isLinux) {
      return DynamicLibrary.open('libbls_ffi.so');
    }
    return DynamicLibrary.process();
  }

  String engineVersion() {
    final fn = _lib.lookupFunction<_VersionNative, _VersionDart>('bls_engine_version');
    final free = _lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
    final ptr = fn();
    final str = ptr.toDartString();
    free(ptr);
    return str;
  }

  String sendPathBlocking(String addr, String path, {int streams = 8}) {
    final fn = _lib.lookupFunction<_SendNative, _SendDart>('bls_send_path_blocking');
    final free = _lib.lookupFunction<_FreeNative, _FreeDart>('bls_free_string');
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
