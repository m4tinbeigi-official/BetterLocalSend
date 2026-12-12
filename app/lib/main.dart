import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:isolate';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:mobile_scanner/mobile_scanner.dart';
import 'bridge/bls_bridge.dart';

void main() {
  runApp(const BetterLocalSendApp());
}

enum QueueItemStatus { queued, sending, paused, completed, cancelled, error }

enum ConflictMode { skipIfHashMatches, autoRename, overwrite }

class TransferQueueItem {
  TransferQueueItem({
    required this.id,
    required this.path,
    required this.name,
    this.status = QueueItemStatus.queued,
    this.selected = false,
    this.jobId,
    this.progress = 0.0,
    this.summary,
    this.errorMessage,
  });

  final String id;
  final String path;
  final String name;
  QueueItemStatus status;
  bool selected;
  int? jobId;
  double progress;
  String? summary;
  String? errorMessage;
}

class TransferHistoryEntry {
  TransferHistoryEntry({
    required this.timestamp,
    required this.target,
    required this.fileName,
    required this.status,
    required this.detail,
  });

  final DateTime timestamp;
  final String target;
  final String fileName;
  final QueueItemStatus status;
  final String detail;
}

class RecipientTarget {
  RecipientTarget({
    required this.id,
    required this.alias,
    required this.addr,
    this.status = QueueItemStatus.queued,
    this.progress = 0.0,
    this.currentFileIndex = 0,
    this.totalFiles = 0,
    this.summary,
    this.jobId,
  });

  final String id;
  final String alias;
  final String addr;
  QueueItemStatus status;
  double progress;
  int currentFileIndex;
  int totalFiles;
  String? summary;
  int? jobId;
}

class BetterLocalSendApp extends StatefulWidget {
  const BetterLocalSendApp({super.key});

  @override
  State<BetterLocalSendApp> createState() => _BetterLocalSendAppState();
}

class _BetterLocalSendAppState extends State<BetterLocalSendApp> {
  ThemeMode _themeMode = ThemeMode.dark;

  void _toggleTheme() {
    setState(() {
      _themeMode =
          _themeMode == ThemeMode.dark ? ThemeMode.light : ThemeMode.dark;
    });
  }

  @override
  Widget build(BuildContext context) {
    const seed = Color(0xFFE0633A);
    return MaterialApp(
      title: 'BetterLocalSend',
      debugShowCheckedModeBanner: false,
      themeMode: _themeMode,
      theme: ThemeData(
        useMaterial3: true,
        brightness: Brightness.light,
        colorScheme: ColorScheme.fromSeed(
          seedColor: seed,
          brightness: Brightness.light,
          surface: const Color(0xFFF7F5F0),
        ),
        scaffoldBackgroundColor: const Color(0xFFF7F5F0),
        cardTheme: CardThemeData(
          elevation: 0,
          color: Colors.white,
          shape: RoundedRectangleBorder(
            borderRadius: BorderRadius.circular(16),
            side: const BorderSide(color: Color(0xFFE5E0D5)),
          ),
        ),
      ),
      darkTheme: ThemeData(
        useMaterial3: true,
        brightness: Brightness.dark,
        colorScheme: ColorScheme.fromSeed(
          seedColor: seed,
          brightness: Brightness.dark,
          surface: const Color(0xFF141413),
        ),
        scaffoldBackgroundColor: const Color(0xFF141413),
        cardTheme: CardThemeData(
          elevation: 0,
          color: const Color(0xFF1D1C1A),
          shape: RoundedRectangleBorder(
            borderRadius: BorderRadius.circular(16),
            side: const BorderSide(color: Color(0xFF2F2D29)),
          ),
        ),
      ),
      home: HomeShell(
        isDark: _themeMode == ThemeMode.dark,
        onToggleTheme: _toggleTheme,
      ),
    );
  }
}

class HomeShell extends StatefulWidget {
  const HomeShell({
    super.key,
    required this.isDark,
    required this.onToggleTheme,
  });

  final bool isDark;
  final VoidCallback onToggleTheme;

  @override
  State<HomeShell> createState() => _HomeShellState();
}

class _HomeShellState extends State<HomeShell> {
  late final BlsEngineBridge _bridge;
  late NetworkHealth _health;
  String _engineVersion = '...';
  int _tabIndex = 0;

  // Receive state
  bool _receiverRunning = false;
  bool _quickSave = true;
  bool _favoritesOnly = false;
  bool _autoFinish = true;
  bool _keepAwake = true;
  bool _adaptiveCompression = true;
  bool _soundOnComplete = true;
  ConflictMode _conflictMode = ConflictMode.skipIfHashMatches;
  final _aliasCtrl = TextEditingController(
      text: Platform.localHostname.trim().isEmpty
          ? 'BetterLocalSend'
          : Platform.localHostname.trim());
  String? _avatarPath;
  final _recvDirCtrl = TextEditingController(text: _defaultDownloadsDir());
  final _recvPinCtrl = TextEditingController();

  // Send & dynamic queue state
  final _targetCtrl = TextEditingController(text: '192.168.1.50:53318');
  final _sendPinCtrl = TextEditingController();
  final _pathCtrl = TextEditingController();
  final _clipCtrl = TextEditingController();
  double _streams = 16;
  int _chunkMb = 4;
  bool _queueRunning = false;
  bool _scanningLan = false;
  String? _pingStatus;
  List<Map<String, dynamic>> _peers = const [];
  final Set<String> _favorites = {};
  final Set<String> _promptedSessions = {};
  final List<TransferQueueItem> _queue = [];
  final List<RecipientTarget> _recipients = [];
  bool _parallelBroadcast = true;
  bool _broadcastRunning = false;
  final List<TransferHistoryEntry> _history = [];
  int _nextId = 1;

  // Web Share state
  bool _webShareRunning = false;
  final _webShareDirCtrl = TextEditingController(text: _defaultDownloadsDir());

  // Optical QR Stream (Camera Chunked Transfer) state
  static const _qrCameraChannel = MethodChannel('better_localsend/qr_camera');
  static const _platformChannel = MethodChannel('better_localsend/platform');
  Process? _wakeProcess;
  final _qrSourceCtrl = TextEditingController();
  final _qrIngestCtrl = TextEditingController();
  int _qrFps = 10;
  int _qrChunkBytes = 420;
  bool _qrEncoding = false;
  bool _qrPlaying = false;
  int _qrFrameIdx = 0;
  int _qrLoopCount = 1;
  String _qrFileName = '';
  int _qrCompressedBytes = 0;
  List<Map<String, dynamic>> _qrFrames = const [];
  Map<String, dynamic>? _qrIngestStatus;
  Timer? _qrPlayTimer;

  Timer? _healthTimer;
  Timer? _incomingTimer;

  static String _defaultDownloadsDir() {
    if (Platform.isAndroid) {
      const androidDl = '/storage/emulated/0/Download';
      if (Directory(androidDl).existsSync()) {
        return '$androidDl/BetterLocalSend';
      }
      return '${Directory.systemTemp.path}/BetterLocalSend';
    }
    if (Platform.isIOS) {
      final home = Platform.environment['HOME'] ?? Directory.systemTemp.path;
      return '$home/Documents/BetterLocalSend';
    }
    final home =
        Platform.environment['HOME'] ?? Platform.environment['USERPROFILE'] ?? '.';
    return '$home${Platform.pathSeparator}Downloads${Platform.pathSeparator}BetterLocalSend';
  }

  @override
  void initState() {
    super.initState();
    _bridge = BlsEngineBridge.tryOpen();
    _engineVersion = _bridge.engineVersion();
    _health = _bridge.networkHealth();
    _loadProfile();
    _bridge.startDiscovery(_currentAlias);
    _peers = _bridge.discoveredPeers();
    _healthTimer =
        Timer.periodic(const Duration(seconds: 4), (_) => _refreshHealth());
    _incomingTimer =
        Timer.periodic(const Duration(seconds: 1), (_) => _pollIncoming());
    _qrCameraChannel.setMethodCallHandler((call) async {
      if (call.method == 'onQrScanned' && call.arguments is String) {
        _ingestQrFrame(call.arguments as String);
      }
    });
    _platformChannel.setMethodCallHandler((call) async {
      if (call.method == 'onSharedFiles' && call.arguments is List) {
        final paths = (call.arguments as List).whereType<String>().toList();
        if (paths.isNotEmpty) {
          setState(() => _tabIndex = 0);
          _enqueuePathList(paths);
        }
      }
    });
    _requestMobilePermissions();
    _applyKeepAwake(_keepAwake);
    // A first-time user should not have to press anything: bring the receiver up
    // on launch so the other device can send to this one immediately.
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (!mounted || _receiverRunning) return;
      if (!_bridge.isLoaded) return;
      _startReceiver();
    });
  }

  Future<void> _enableBluetoothAssist() async {
    if (Platform.isAndroid || Platform.isIOS) {
      try {
        await _platformChannel.invokeMethod('enableBluetooth');
      } catch (_) {}
    }
    final addr = _targetCtrl.text.trim();
    if (addr.isNotEmpty) {
      await Isolate.run(() {
        final b = BlsEngineBridge.tryOpen();
        return b.syncClipboard(addr, '__BLS_BT_ASSIST__', _currentAlias);
      });
    }
    _showSnack('Bluetooth assist enabled & receiver notified.');
  }

  Future<void> _requestMobilePermissions() async {
    if (!(Platform.isAndroid || Platform.isIOS)) return;
    try {
      await _platformChannel.invokeMethod('requestPermissions');
    } catch (_) {}
  }

  Future<void> _applyKeepAwake(bool enabled) async {
    _wakeProcess?.kill();
    _wakeProcess = null;
    if (Platform.isAndroid || Platform.isIOS) {
      try {
        await _platformChannel.invokeMethod('setKeepAwake', enabled);
      } catch (_) {}
      return;
    }
    if (!enabled) return;
    try {
      if (Platform.isMacOS) {
        _wakeProcess = await Process.start('caffeinate', ['-i', '-w', '$pid']);
      } else if (Platform.isLinux) {
        _wakeProcess = await Process.start('systemd-inhibit', [
          '--what=idle',
          '--who=BetterLocalSend',
          '--why=Active file transfer',
          'sleep',
          'infinity',
        ]);
      }
    } catch (_) {}
  }

  String get _currentAlias {
    final t = _aliasCtrl.text.trim();
    if (t.isNotEmpty) return t;
    final host = Platform.localHostname.trim();
    return host.isNotEmpty ? host : 'BetterLocalSend';
  }

  File _profileFile() {
    if (Platform.isAndroid) {
      return File('${Directory.systemTemp.path}/.betterlocalsend_profile.json');
    }
    if (Platform.isIOS) {
      final home = Platform.environment['HOME'] ?? Directory.systemTemp.path;
      return File('$home/Documents/.betterlocalsend_profile.json');
    }
    final home = Platform.environment['HOME'] ??
        Platform.environment['USERPROFILE'] ??
        '.';
    return File('$home${Platform.pathSeparator}.betterlocalsend_profile.json');
  }

  void _loadProfile() {
    try {
      final f = _profileFile();
      if (!f.existsSync()) return;
      final data = jsonDecode(f.readAsStringSync()) as Map<String, dynamic>;
      final savedAlias = (data['alias'] as String?)?.trim();
      final savedAvatar = (data['avatar_path'] as String?)?.trim();
      if (savedAlias != null && savedAlias.isNotEmpty) {
        _aliasCtrl.text = savedAlias;
      }
      if (savedAvatar != null &&
          savedAvatar.isNotEmpty &&
          File(savedAvatar).existsSync()) {
        _avatarPath = savedAvatar;
      }
      final favs = data['favorites'];
      if (favs is List) {
        _favorites
          ..clear()
          ..addAll(favs.whereType<String>());
      }
    } catch (_) {}
  }

  void _saveProfile() {
    try {
      _profileFile().writeAsStringSync(jsonEncode({
        'alias': _currentAlias,
        'avatar_path': _avatarPath,
        'favorites': _favorites.toList(),
      }));
    } catch (_) {}
  }

  Future<List<String>> _pickPathsNative({
    required bool multiple,
    required bool directoriesOnly,
    bool imagesOnly = false,
  }) async {
    try {
      if (Platform.isMacOS) {
        final script = directoriesOnly
            ? 'POSIX path of (choose folder with prompt "Select folder to send")'
            : imagesOnly
                ? 'POSIX path of (choose file of type {"public.image"} with prompt "Select profile photo")'
                : multiple
                    ? 'set fs to choose file with prompt "Select files or mobile apps (.apk, .ipa, ...)" with multiple selections allowed\nset out to ""\nrepeat with f in fs\nset out to out & POSIX path of f & linefeed\nend repeat\nreturn out'
                    : 'POSIX path of (choose file with prompt "Select file")';
        final res = await Process.run('osascript', ['-e', script]);
        if (res.exitCode != 0) return const [];
        return res.stdout
            .toString()
            .split('\n')
            .map((e) => e.trim())
            .where((e) => e.isNotEmpty)
            .toList();
      }
      if (Platform.isLinux) {
        try {
          final args = <String>['--file-selection'];
          if (directoriesOnly) args.add('--directory');
          if (multiple && !directoriesOnly) {
            args.addAll(['--multiple', '--separator=\n']);
          }
          if (imagesOnly) {
            args.add('--file-filter=Images | *.png *.jpg *.jpeg *.webp');
          }
          final res = await Process.run('zenity', args);
          if (res.exitCode != 0) return const [];
          return res.stdout
              .toString()
              .split('\n')
              .map((e) => e.trim())
              .where((e) => e.isNotEmpty)
              .toList();
        } catch (_) {
          // Fallback to KDE kdialog if zenity is unavailable
          final kArgs = <String>[
            directoriesOnly ? '--getexistingdirectory' : '--getopenfilename',
            Platform.environment['HOME'] ?? '.',
          ];
          if (multiple && !directoriesOnly) kArgs.add('--multiple');
          final res = await Process.run('kdialog', kArgs);
          if (res.exitCode != 0) return const [];
          return res.stdout
              .toString()
              .split(RegExp(r'[\n\s]+'))
              .map((e) => e.trim())
              .where((e) => e.isNotEmpty)
              .toList();
        }
      }
      if (Platform.isWindows) {
        final ps = directoriesOnly
            ? r'Add-Type -AssemblyName System.Windows.Forms; $d=New-Object System.Windows.Forms.FolderBrowserDialog; if($d.ShowDialog() -eq "OK"){$d.SelectedPath}'
            : imagesOnly
                ? r'Add-Type -AssemblyName System.Windows.Forms; $f=New-Object System.Windows.Forms.OpenFileDialog; $f.Filter="Images|*.png;*.jpg;*.jpeg;*.webp"; if($f.ShowDialog() -eq "OK"){$f.FileName}'
                : r'Add-Type -AssemblyName System.Windows.Forms; $f=New-Object System.Windows.Forms.OpenFileDialog; $f.Multiselect=$true; if($f.ShowDialog() -eq "OK"){$f.FileNames}';
        final res = await Process.run('powershell', ['-NoProfile', '-Command', ps]);
        if (res.exitCode != 0) return const [];
        return res.stdout
            .toString()
            .split(RegExp(r'[\r\n]+'))
            .map((e) => e.trim())
            .where((e) => e.isNotEmpty)
            .toList();
      }
    } catch (_) {}
    return const [];
  }

  Future<void> _pickAvatarPhoto() async {
    final picked = await _pickPathsNative(
      multiple: false,
      directoriesOnly: false,
      imagesOnly: true,
    );
    if (picked.isEmpty) return;
    setState(() => _avatarPath = picked.first);
    _saveProfile();
    _showSnack('Profile photo updated');
  }

  Future<void> _browseAndQueueFiles() async {
    if (Platform.isAndroid || Platform.isIOS) {
      await _openMobileFilePicker(directoriesOnly: false);
      return;
    }
    final picked = await _pickPathsNative(multiple: true, directoriesOnly: false);
    if (picked.isEmpty) {
      _showSnack('No files selected (or paste paths directly).');
      return;
    }
    _enqueuePathList(picked);
  }

  /// One-tap path for beginners: pick files and start sending immediately,
  /// with no queue step and no second button press.
  Future<void> _sendFilesNow() async {
    final target = _targetCtrl.text.trim();
    if (target.isEmpty) {
      _showSnack('Pick a device first. If none is listed, tap Find Devices.');
      return;
    }
    if (Platform.isAndroid || Platform.isIOS) {
      await _openMobileFilePicker(directoriesOnly: false, autoStart: true);
      return;
    }
    final picked = await _pickPathsNative(multiple: true, directoriesOnly: false);
    if (picked.isEmpty) return;
    _enqueuePathList(picked);
    if (!_queueRunning) {
      await _startOrContinueQueue();
    }
  }

  Future<void> _browseAndQueueFolder() async {
    if (Platform.isAndroid || Platform.isIOS) {
      await _openMobileFilePicker(directoriesOnly: true);
      return;
    }
    final picked = await _pickPathsNative(multiple: false, directoriesOnly: true);
    if (picked.isEmpty) return;
    _enqueuePathList(picked);
  }

  Future<void> _openMobileFilePicker({required bool directoriesOnly, bool autoStart = false}) async {
    var currentDir = Directory(_recvDirCtrl.text.trim());
    if (!currentDir.existsSync()) {
      currentDir = Directory(_defaultDownloadsDir());
      if (!currentDir.existsSync()) {
        currentDir = Directory.systemTemp;
      }
    }
    final selected = <String>{};

    await showDialog<void>(
      context: context,
      builder: (ctx) => StatefulBuilder(
        builder: (ctx, setDlgState) {
          List<FileSystemEntity> entries = [];
          try {
            entries = currentDir.listSync()
              ..sort((a, b) => a.path.compareTo(b.path));
          } catch (_) {}
          return AlertDialog(
            title: Text(directoriesOnly ? 'Select Folder' : 'Select Files / Apps'),
            content: SizedBox(
              width: 380,
              height: 360,
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Row(
                    children: [
                      IconButton(
                        tooltip: 'Up',
                        onPressed: () {
                          setDlgState(() => currentDir = currentDir.parent);
                        },
                        icon: const Icon(Icons.arrow_upward_rounded),
                      ),
                      Expanded(
                        child: Text(currentDir.path,
                            overflow: TextOverflow.ellipsis,
                            style: Theme.of(ctx).textTheme.bodySmall),
                      ),
                    ],
                  ),
                  const Divider(),
                  Expanded(
                    child: entries.isEmpty
                        ? const Center(child: Text('Folder is empty or inaccessible'))
                        : ListView.builder(
                            itemCount: entries.length,
                            itemBuilder: (_, i) {
                              final e = entries[i];
                              final isDir = e is Directory;
                              final name = e.path
                                  .split(Platform.pathSeparator)
                                  .where((s) => s.isNotEmpty)
                                  .lastOrNull ??
                                  e.path;
                              final checked = selected.contains(e.path);
                              return ListTile(
                                dense: true,
                                leading: Icon(isDir
                                    ? Icons.folder_rounded
                                    : _iconForPath(e.path)),
                                title: Text(name, overflow: TextOverflow.ellipsis),
                                trailing: (isDir && !directoriesOnly)
                                    ? const Icon(Icons.chevron_right_rounded)
                                    : Checkbox(
                                        value: checked,
                                        onChanged: (v) {
                                          setDlgState(() {
                                            if (v == true) {
                                              selected.add(e.path);
                                            } else {
                                              selected.remove(e.path);
                                            }
                                          });
                                        },
                                      ),
                                onTap: () {
                                  if (isDir && !directoriesOnly) {
                                    setDlgState(() => currentDir = e);
                                  } else {
                                    setDlgState(() {
                                      if (checked) {
                                        selected.remove(e.path);
                                      } else {
                                        selected.add(e.path);
                                      }
                                    });
                                  }
                                },
                              );
                            },
                          ),
                  ),
                ],
              ),
            ),
            actions: [
              TextButton(
                onPressed: () => Navigator.of(ctx).pop(),
                child: const Text('Cancel'),
              ),
              FilledButton(
                onPressed: () {
                  Navigator.of(ctx).pop();
                  if (selected.isNotEmpty) {
                    final paths = selected.toList();
                    _enqueuePathList(paths);
                    if (autoStart && !_queueRunning) {
                      _startOrContinueQueue();
                    }
                  }
                },
                child: Text(autoStart
                    ? 'Send (${selected.length})'
                    : 'Add (${selected.length})'),
              ),
            ],
          );
        },
      ),
    );
  }

  void _enqueuePathList(List<String> paths) {
    setState(() {
      for (final p in paths) {
        final name =
            p.split(Platform.pathSeparator).where((e) => e.isNotEmpty).lastOrNull ?? p;
        _queue.add(
          TransferQueueItem(
            id: 'q_${_nextId++}',
            path: p,
            name: name,
          ),
        );
      }
    });
    _showSnack('Added ${paths.length} item(s) to transfer queue.');
  }

  Widget _buildAvatarWidget({double radius = 16}) {
    final path = _avatarPath;
    if (path != null && File(path).existsSync()) {
      return CircleAvatar(
        radius: radius,
        backgroundImage: FileImage(File(path)),
      );
    }
    return CircleAvatar(
      radius: radius,
      child: Icon(Icons.person_rounded, size: radius * 1.15),
    );
  }

  Future<void> _openProfileDialog() async {
    final nameCtrl = TextEditingController(text: _currentAlias);
    final photoCtrl = TextEditingController(text: _avatarPath ?? '');
    await showDialog<void>(
      context: context,
      builder: (ctx) => StatefulBuilder(
        builder: (ctx, setDlgState) => AlertDialog(
          title: const Text('Device Profile'),
          content: SizedBox(
            width: 400,
            child: Column(
              mainAxisSize: MainAxisSize.min,
              children: [
                _buildAvatarWidget(radius: 34),
                const SizedBox(height: 12),
                Wrap(
                  spacing: 8,
                  children: [
                    FilledButton.tonalIcon(
                      onPressed: () async {
                        await _pickAvatarPhoto();
                        photoCtrl.text = _avatarPath ?? '';
                        setDlgState(() {});
                      },
                      icon: const Icon(Icons.photo_library_rounded, size: 18),
                      label: const Text('Choose Photo'),
                    ),
                    if (_avatarPath != null)
                      TextButton(
                        onPressed: () {
                          setState(() => _avatarPath = null);
                          photoCtrl.clear();
                          _saveProfile();
                          setDlgState(() {});
                        },
                        child: const Text('Remove'),
                      ),
                  ],
                ),
                const SizedBox(height: 14),
                TextField(
                  controller: nameCtrl,
                  decoration: InputDecoration(
                    labelText: 'Profile Name (Default: ${Platform.localHostname})',
                    border: const OutlineInputBorder(),
                  ),
                ),
                const SizedBox(height: 10),
                TextField(
                  controller: photoCtrl,
                  decoration: const InputDecoration(
                    labelText: 'Photo Path (optional)',
                    hintText: '/path/to/avatar.png',
                    border: OutlineInputBorder(),
                  ),
                ),
              ],
            ),
          ),
          actions: [
            TextButton(
              onPressed: () {
                nameCtrl.text = Platform.localHostname;
              },
              child: const Text('Use System Name'),
            ),
            TextButton(
              onPressed: () => Navigator.of(ctx).pop(),
              child: const Text('Cancel'),
            ),
            FilledButton(
              onPressed: () {
                setState(() {
                  _aliasCtrl.text = nameCtrl.text.trim().isEmpty
                      ? Platform.localHostname
                      : nameCtrl.text.trim();
                  final p = photoCtrl.text.trim();
                  _avatarPath = p.isNotEmpty && File(p).existsSync() ? p : null;
                });
                _saveProfile();
                _bridge.startDiscovery(_currentAlias);
                Navigator.of(ctx).pop();
              },
              child: const Text('Save'),
            ),
          ],
        ),
      ),
    );
    nameCtrl.dispose();
    photoCtrl.dispose();
  }

  @override
  void dispose() {
    _wakeProcess?.kill();
    _healthTimer?.cancel();
    _incomingTimer?.cancel();
    _qrPlayTimer?.cancel();
    _aliasCtrl.dispose();
    _recvDirCtrl.dispose();
    _recvPinCtrl.dispose();
    _targetCtrl.dispose();
    _sendPinCtrl.dispose();
    _pathCtrl.dispose();
    _clipCtrl.dispose();
    _webShareDirCtrl.dispose();
    _qrSourceCtrl.dispose();
    _qrIngestCtrl.dispose();
    super.dispose();
  }

  void _syncReceiverPolicy() {
    if (!_receiverRunning) return;
    _bridge.setReceiverPolicy(
      quickSave: _quickSave,
      conflictMode: _conflictMode.index,
      pin: _recvPinCtrl.text.trim(),
    );
  }

  Future<void> _pollIncoming() async {
    if (!mounted || !_receiverRunning || _quickSave) return;
    final pending = _bridge.pendingIncoming();
    for (final req in pending) {
      final sid = req['session_id'] as String? ?? '';
      if (sid.isEmpty || _promptedSessions.contains(sid)) continue;
      _promptedSessions.add(sid);
      final sender = req['sender_alias'] as String? ?? 'Unknown';
      final count = req['file_count'] ?? 1;
      final totalBytes = (req['total_bytes'] as num?)?.toInt() ?? 0;
      final mb = (totalBytes / (1024 * 1024)).toStringAsFixed(2);
      final names = (req['file_names'] as List?)?.join(', ') ?? '';

      if (!mounted) return;
      final accept = await showDialog<bool>(
        context: context,
        barrierDismissible: false,
        builder: (ctx) => AlertDialog(
          title: Text('Incoming Transfer from $sender'),
          content: Text(
            '$count file(s) • $mb MB\n$names',
          ),
          actions: [
            TextButton(
              onPressed: () => Navigator.of(ctx).pop(false),
              child: const Text('Decline'),
            ),
            FilledButton(
              onPressed: () => Navigator.of(ctx).pop(true),
              child: const Text('Accept'),
            ),
          ],
        ),
      );
      _bridge.respondIncoming(sid, accept ?? false);
    }
  }

  void _refreshHealth() {
    if (!mounted) return;
    setState(() {
      _health = _bridge.networkHealth();
      _peers = _bridge.discoveredPeers();
    });
  }

  void _showSnack(String msg) {
    if (!mounted) return;
    ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(msg)));
  }

  void _startReceiver() {
    final code = _bridge.startReceiver(
      '0.0.0.0:53318',
      _recvDirCtrl.text.trim(),
      _aliasCtrl.text.trim().isEmpty
          ? 'BetterLocalSend'
          : _aliasCtrl.text.trim(),
    );
    setState(() {
      _receiverRunning = code == 0;
    });
    _syncReceiverPolicy();
    _showSnack(
      code == 0
          ? 'Ready to receive files. Keep this window open.'
          : 'Could not start receiving (code $code). Try restarting the app.',
    );
  }

  void _startWebShare() {
    final dir = _webShareDirCtrl.text.trim();
    final code = _bridge.startWebShare('0.0.0.0:18080', dir, dir);
    setState(() {
      _webShareRunning = code == 0;
    });
  }

  void _addPathsToQueue() {
    final raw = _pathCtrl.text.trim();
    if (raw.isEmpty) {
      _showSnack('Enter one or more file/folder paths (one per line or ; separated).');
      return;
    }
    final parts = raw
        .split(RegExp(r'[\n;]+'))
        .map((s) => s.trim())
        .where((s) => s.isNotEmpty)
        .toList();
    if (parts.isEmpty) return;

    setState(() {
      for (final p in parts) {
        final name = p.split(Platform.pathSeparator).where((e) => e.isNotEmpty).lastOrNull ?? p;
        _queue.add(
          TransferQueueItem(
            id: 'q_${_nextId++}',
            path: p,
            name: name,
          ),
        );
      }
      _pathCtrl.clear();
    });
    _showSnack('Added ${parts.length} item(s) to transfer queue.');
    if (_queueRunning) {
      // Active worker loop will automatically pick up newly queued items.
      return;
    }
  }

  Future<void> _startOrContinueQueue() async {
    final addr = _targetCtrl.text.trim();
    if (addr.isEmpty) {
      _showSnack('Enter target device IP:Port first.');
      return;
    }
    if (_pathCtrl.text.trim().isNotEmpty) {
      _addPathsToQueue();
    }
    if (_queue.where((e) => e.status == QueueItemStatus.queued).isEmpty) {
      _showSnack('No queued files to send.');
      return;
    }
    if (_queueRunning) return;

    setState(() => _queueRunning = true);
    final streams = _streams.round();

    while (mounted) {
      final idx = _queue.indexWhere((e) => e.status == QueueItemStatus.queued);
      if (idx == -1) break;

      final item = _queue[idx];
      final jobId = _bridge.startSendJobEx(
        addr,
        item.path,
        alias: _currentAlias,
        pin: _sendPinCtrl.text.trim(),
        streams: streams,
        useCompression: _adaptiveCompression,
        chunkMb: _chunkMb,
      );
      if (jobId == 0) {
        setState(() {
          item.status = QueueItemStatus.error;
          item.errorMessage = _bridge.isLoaded
              ? 'Invalid target address ($addr)'
              : 'Rust FFI library not loaded';
          _history.insert(
            0,
            TransferHistoryEntry(
              timestamp: DateTime.now(),
              target: addr,
              fileName: item.name,
              status: item.status,
              detail: item.errorMessage ?? 'Failed',
            ),
          );
        });
        continue;
      }

      setState(() {
        item.jobId = jobId;
        item.status = QueueItemStatus.sending;
        item.errorMessage = null;
      });

      Map<String, dynamic> status = {'state': 'running'};
      while (mounted) {
        await Future.delayed(const Duration(milliseconds: 200));
        status = _bridge.jobStatus(jobId);
        if (status['state'] != 'running') break;
        final pct = ((status['percent'] as num?) ?? 0).toDouble();
        final liveMbps = ((status['live_mbps'] as num?) ?? 0).toStringAsFixed(1);
        setState(() {
          item.progress = (pct / 100.0).clamp(0.0, 1.0);
          item.summary = '${pct.toStringAsFixed(0)}% • $liveMbps MB/s';
        });
      }

      if (!mounted) break;
      final stateStr = status['state'] as String? ?? 'error';
      setState(() {
        if (stateStr == 'done') {
          item.status = QueueItemStatus.completed;
          item.progress = 1.0;
          final mbps = ((status['effective_mbps'] as num?) ?? 0).toStringAsFixed(2);
          final filesSent = status['files_sent'] ?? 1;
          final skipped = status['files_skipped'] ?? 0;
          item.summary = '$filesSent sent, $skipped skipped • $mbps MB/s';
        } else if (stateStr == 'paused') {
          item.status = QueueItemStatus.paused;
          item.summary = 'Paused (resume ready)';
        } else if (stateStr == 'cancelled') {
          item.status = QueueItemStatus.cancelled;
          item.summary = 'Cancelled';
        } else {
          item.status = QueueItemStatus.error;
          item.errorMessage = status['error'] as String? ?? 'Transfer failed';
        }
        _history.insert(
          0,
          TransferHistoryEntry(
            timestamp: DateTime.now(),
            target: addr,
            fileName: item.name,
            status: item.status,
            detail: item.summary ?? item.errorMessage ?? stateStr,
          ),
        );
      });
    }

    if (mounted) {
      setState(() => _queueRunning = false);
      if (_soundOnComplete) {
        SystemSound.play(SystemSoundType.click);
      }
    }
  }

  void _pauseItem(TransferQueueItem item) {
    if (item.status == QueueItemStatus.sending && item.jobId != null) {
      _bridge.pauseJob(item.jobId!);
    } else if (item.status == QueueItemStatus.queued) {
      setState(() {
        item.status = QueueItemStatus.paused;
        item.summary = 'Paused before send';
      });
    }
  }

  void _resumeItem(TransferQueueItem item) {
    if (item.status == QueueItemStatus.paused ||
        item.status == QueueItemStatus.error) {
      setState(() {
        item.status = QueueItemStatus.queued;
        item.errorMessage = null;
        item.summary = null;
      });
      if (!_queueRunning) {
        _startOrContinueQueue();
      }
    }
  }

  void _cancelItem(TransferQueueItem item) {
    if (item.status == QueueItemStatus.sending && item.jobId != null) {
      _bridge.cancelJob(item.jobId!);
    } else if (item.status != QueueItemStatus.completed) {
      setState(() {
        item.status = QueueItemStatus.cancelled;
        item.summary = 'Cancelled';
      });
    }
  }

  void _batchAction(String action) {
    final selected = _queue.where((e) => e.selected).toList();
    if (selected.isEmpty) {
      _showSnack('Select at least one file in the queue first.');
      return;
    }
    for (final item in selected) {
      if (action == 'pause') _pauseItem(item);
      if (action == 'resume') _resumeItem(item);
      if (action == 'cancel') _cancelItem(item);
    }
    setState(() {
      for (final item in selected) {
        item.selected = false;
      }
    });
  }

  void _toggleSelectAll(bool selectAll) {
    setState(() {
      for (final item in _queue) {
        item.selected = selectAll;
      }
    });
  }

  void _clearFinished() {
    setState(() {
      _queue.removeWhere((e) =>
          e.status == QueueItemStatus.completed ||
          e.status == QueueItemStatus.cancelled);
    });
  }

  Future<void> _fastScanLan() async {
    if (_scanningLan) return;
    setState(() => _scanningLan = true);
    final found = await Isolate.run(() {
      final b = BlsEngineBridge.tryOpen();
      return b.fastScanLan(port: 53318);
    });
    if (!mounted) return;
    setState(() {
      _scanningLan = false;
      if (found.isNotEmpty) {
        _peers = found;
      }
    });
    _showSnack('LAN scan finished: ${_peers.length} device(s) found');
  }

  void _addRecipient(String alias, String addr) {
    final trimmed = addr.trim();
    if (trimmed.isEmpty) return;
    if (_recipients.any((r) => r.addr == trimmed)) {
      _showSnack('$alias is already in recipients list.');
      return;
    }
    setState(() {
      _recipients.add(
        RecipientTarget(
          id: 'r_${_nextId++}',
          alias: alias,
          addr: trimmed,
        ),
      );
    });
    _showSnack('Added recipient: $alias');
  }

  void _prioritizeRecipient(RecipientTarget r) {
    setState(() {
      _recipients.remove(r);
      _recipients.insert(0, r);
      if (r.status == QueueItemStatus.paused) {
        r.status = QueueItemStatus.queued;
      }
    });
    _showSnack('${r.alias} moved to top priority (Send First)');
  }

  void _pauseRecipient(RecipientTarget r) {
    if (r.status == QueueItemStatus.sending && r.jobId != null) {
      _bridge.pauseJob(r.jobId!);
    } else if (r.status == QueueItemStatus.queued) {
      setState(() {
        r.status = QueueItemStatus.paused;
        r.summary = 'Paused';
      });
    }
  }

  void _resumeRecipient(RecipientTarget r) {
    if (r.status == QueueItemStatus.paused ||
        r.status == QueueItemStatus.error) {
      setState(() {
        r.status = QueueItemStatus.queued;
        r.summary = null;
      });
      if (!_broadcastRunning) {
        _startMultiRecipientBroadcast();
      }
    }
  }

  void _cancelRecipient(RecipientTarget r) {
    if (r.status == QueueItemStatus.sending && r.jobId != null) {
      _bridge.cancelJob(r.jobId!);
    } else if (r.status != QueueItemStatus.completed) {
      setState(() {
        r.status = QueueItemStatus.cancelled;
        r.summary = 'Cancelled';
      });
    }
  }

  Future<void> _sendFilesToRecipient(RecipientTarget r) async {
    final files = _queue
        .where((q) => q.status != QueueItemStatus.cancelled)
        .toList();
    if (files.isEmpty) return;

    setState(() {
      r.status = QueueItemStatus.sending;
      r.totalFiles = files.length;
      r.currentFileIndex = 0;
      r.progress = 0.0;
    });

    final streams = _streams.round();
    for (var i = 0; i < files.length; i++) {
      if (!mounted) return;
      if (r.status == QueueItemStatus.paused ||
          r.status == QueueItemStatus.cancelled) {
        return;
      }
      final f = files[i];
      final jobId = _bridge.startSendJobEx(
        r.addr,
        f.path,
        alias: _currentAlias,
        pin: _sendPinCtrl.text.trim(),
        streams: streams,
        useCompression: _adaptiveCompression,
        chunkMb: _chunkMb,
      );
      if (jobId == 0) {
        setState(() {
          r.status = QueueItemStatus.error;
          r.summary = 'Invalid target or FFI not loaded';
        });
        return;
      }
      setState(() {
        r.jobId = jobId;
        r.currentFileIndex = i + 1;
      });

      Map<String, dynamic> status = {'state': 'running'};
      while (mounted) {
        await Future.delayed(const Duration(milliseconds: 200));
        status = _bridge.jobStatus(jobId);
        if (status['state'] != 'running') break;
        final pct = ((status['percent'] as num?) ?? 0).toDouble();
        final mbps = ((status['live_mbps'] as num?) ?? 0).toStringAsFixed(1);
        setState(() {
          r.progress = ((i + (pct / 100.0)) / files.length).clamp(0.0, 1.0);
          r.summary = 'File ${i + 1}/${files.length} • ${pct.toStringAsFixed(0)}% • $mbps MB/s';
        });
      }

      if (!mounted) return;
      final st = status['state'] as String? ?? 'error';
      if (st == 'paused') {
        setState(() {
          r.status = QueueItemStatus.paused;
          r.summary = 'Paused at file ${i + 1}/${files.length}';
        });
        return;
      }
      if (st == 'cancelled') {
        setState(() {
          r.status = QueueItemStatus.cancelled;
          r.summary = 'Cancelled';
        });
        return;
      }
      if (st != 'done') {
        setState(() {
          r.status = QueueItemStatus.error;
          r.summary = status['error'] as String? ?? 'Failed';
        });
        return;
      }
    }

    if (mounted) {
      setState(() {
        r.status = QueueItemStatus.completed;
        r.progress = 1.0;
        r.summary = 'All ${files.length} file(s) sent';
        _history.insert(
          0,
          TransferHistoryEntry(
            timestamp: DateTime.now(),
            target: '${r.alias} (${r.addr})',
            fileName: '${files.length} file(s)',
            status: QueueItemStatus.completed,
            detail: 'Broadcast complete',
          ),
        );
      });
    }
  }

  Future<void> _startMultiRecipientBroadcast() async {
    if (_pathCtrl.text.trim().isNotEmpty) {
      _addPathsToQueue();
    }
    if (_queue.where((q) => q.status != QueueItemStatus.cancelled).isEmpty) {
      _showSnack('Add at least one file to the queue first.');
      return;
    }
    if (_recipients.isEmpty && _targetCtrl.text.trim().isNotEmpty) {
      _addRecipient('Target', _targetCtrl.text.trim());
    }
    if (_recipients.where((r) => r.status == QueueItemStatus.queued).isEmpty) {
      _showSnack('No queued recipients.');
      return;
    }
    if (_broadcastRunning) return;

    setState(() => _broadcastRunning = true);
    if (_parallelBroadcast) {
      final active = _recipients
          .where((r) => r.status == QueueItemStatus.queued)
          .toList();
      await Future.wait(active.map(_sendFilesToRecipient));
    } else {
      while (mounted) {
        final nextIdx =
            _recipients.indexWhere((r) => r.status == QueueItemStatus.queued);
        if (nextIdx == -1) break;
        await _sendFilesToRecipient(_recipients[nextIdx]);
      }
    }
    if (mounted) {
      setState(() => _broadcastRunning = false);
      if (_soundOnComplete) SystemSound.play(SystemSoundType.click);
    }
  }

  Future<void> _openInstantQrShare() async {
    if (_pathCtrl.text.trim().isNotEmpty) {
      _addPathsToQueue();
    }
    final paths = _queue
        .where((q) => q.status != QueueItemStatus.cancelled)
        .map((q) => q.path)
        .toList();
    if (paths.isEmpty) {
      _showSnack('Select or add files first to generate an Instant QR.');
      return;
    }
    _bridge.setQrShareFiles(paths);
    if (!_webShareRunning) {
      _startWebShare();
    }
    final hostIp =
        _health.lanIps.isNotEmpty ? _health.lanIps.first : '127.0.0.1';
    final url = 'http://$hostIp:18080';
    final qr = _bridge.qrMatrix(url);
    final size = (qr['size'] as num?)?.toInt() ?? 0;
    final mods = (qr['modules'] as List?)?.cast<int>() ?? const <int>[];

    if (!mounted) return;
    Timer? pollTimer;
    await showDialog<void>(
      context: context,
      builder: (ctx) => StatefulBuilder(
        builder: (ctx, setDlgState) {
          pollTimer ??= Timer.periodic(const Duration(milliseconds: 800), (_) {
            if (ctx.mounted) setDlgState(() {});
          });
          final visitors = _bridge.qrRequests();
          return AlertDialog(
            title: const Text('Instant QR Share (Approval Required)'),
            content: SizedBox(
              width: 400,
              child: SingleChildScrollView(
                child: Column(
                  mainAxisSize: MainAxisSize.min,
                  children: [
                    Text(
                      'Scan this QR to request access to ${paths.length} file(s). Nobody can download until you approve them below.',
                      textAlign: TextAlign.center,
                    ),
                    const SizedBox(height: 14),
                    if (size > 0 && mods.length == size * size)
                      Container(
                        padding: const EdgeInsets.all(12),
                        decoration: BoxDecoration(
                          color: Colors.white,
                          borderRadius: BorderRadius.circular(14),
                        ),
                        child: CustomPaint(
                          size: const Size(175, 175),
                          painter: _QrPainter(size: size, modules: mods),
                        ),
                      )
                    else
                      const Text('QR unavailable (FFI not loaded)'),
                    const SizedBox(height: 10),
                    SelectableText(
                      url,
                      style: const TextStyle(
                          fontFamily: 'monospace', fontWeight: FontWeight.w600),
                    ),
                    const SizedBox(height: 14),
                    const Divider(),
                    Align(
                      alignment: Alignment.centerLeft,
                      child: Text(
                        'People Requesting to Receive (${visitors.length})',
                        style: const TextStyle(fontWeight: FontWeight.w700),
                      ),
                    ),
                    const SizedBox(height: 6),
                    if (visitors.isEmpty)
                      const Padding(
                        padding: EdgeInsets.symmetric(vertical: 8),
                        child: Text('Waiting for someone to scan the QR...'),
                      )
                    else
                      ...visitors.map((v) {
                        final cid = v['client_id'] as String? ?? '';
                        final name = v['name'] as String? ?? 'Device';
                        final ip = v['ip'] as String? ?? '';
                        final st = v['status'] as String? ?? 'pending';
                        return ListTile(
                          dense: true,
                          contentPadding: EdgeInsets.zero,
                          leading: Icon(
                            st == 'approved'
                                ? Icons.check_circle_rounded
                                : st == 'declined'
                                    ? Icons.block_rounded
                                    : Icons.hourglass_top_rounded,
                            color: st == 'approved'
                                ? Colors.green
                                : st == 'declined'
                                    ? Colors.red
                                    : Colors.orange,
                          ),
                          title: Text(name, overflow: TextOverflow.ellipsis),
                          subtitle: Text('$ip • ${st.toUpperCase()}'),
                          trailing: Row(
                            mainAxisSize: MainAxisSize.min,
                            children: [
                              if (st != 'approved')
                                IconButton(
                                  tooltip: 'Approve',
                                  onPressed: () {
                                    _bridge.respondQrClient(cid, true);
                                    setDlgState(() {});
                                  },
                                  icon: const Icon(Icons.check_rounded,
                                      color: Colors.green),
                                ),
                              if (st != 'declined')
                                IconButton(
                                  tooltip: 'Decline',
                                  onPressed: () {
                                    _bridge.respondQrClient(cid, false);
                                    setDlgState(() {});
                                  },
                                  icon: const Icon(Icons.close_rounded,
                                      color: Colors.red),
                                ),
                            ],
                          ),
                        );
                      }),
                  ],
                ),
              ),
            ),
            actions: [
              TextButton(
                onPressed: () {
                  Clipboard.setData(ClipboardData(text: url));
                  _showSnack('Link copied: $url');
                },
                child: const Text('Copy Link'),
              ),
              FilledButton(
                onPressed: () => Navigator.of(ctx).pop(),
                child: const Text('Done'),
              ),
            ],
          );
        },
      ),
    );
    pollTimer?.cancel();
  }

  Future<void> _pingTarget() async {
    final addr = _targetCtrl.text.trim();
    if (addr.isEmpty) return;
    setState(() => _pingStatus = 'Pinging $addr...');
    final res = await Isolate.run(() {
      final b = BlsEngineBridge.tryOpen();
      return b.pingPeer(addr);
    });
    if (!mounted) return;
    setState(() {
      if (res['ok'] == true) {
        final peer = res['peer'] as Map<String, dynamic>?;
        _pingStatus = 'Reachable: ${peer?['alias'] ?? addr} (${peer?['device_type'] ?? 'Peer'})';
      } else {
        _pingStatus = 'Unreachable: ${res['error']}';
      }
    });
  }

  Future<void> _sendClipboard() async {
    final addr = _targetCtrl.text.trim();
    var text = _clipCtrl.text.trim();
    if (text.isEmpty) {
      final data = await Clipboard.getData(Clipboard.kTextPlain);
      text = data?.text?.trim() ?? '';
    }
    if (addr.isEmpty || text.isEmpty) {
      _showSnack('Enter target IP:Port and clipboard text.');
      return;
    }
    final alias = _aliasCtrl.text.trim().isEmpty ? 'BetterLocalSend' : _aliasCtrl.text.trim();
    final res = await Isolate.run(() {
      final b = BlsEngineBridge.tryOpen();
      return b.syncClipboard(addr, text, alias);
    });
    _showSnack(res['ok'] == true
        ? 'Clipboard synced to $addr'
        : 'Clipboard sync failed: ${res['error']}');
  }

  Future<void> _openExternalUrl(String url) async {
    try {
      if (Platform.isMacOS) {
        await Process.run('open', [url]);
      } else if (Platform.isLinux) {
        await Process.run('xdg-open', [url]);
      } else if (Platform.isWindows) {
        await Process.run('cmd', ['/c', 'start', url]);
      }
    } catch (_) {
      await Clipboard.setData(ClipboardData(text: url));
      _showSnack('Copied link: $url');
    }
  }

  Future<void> _startQrStreamSend() async {
    final path = _qrSourceCtrl.text.trim();
    if (path.isEmpty) {
      _showSnack('Select or enter a file path for QR Stream.');
      return;
    }
    setState(() {
      _qrEncoding = true;
      _qrPlaying = false;
    });
    _qrPlayTimer?.cancel();
    final bytes = _qrChunkBytes;
    final res = await Isolate.run(() {
      final b = BlsEngineBridge.tryOpen();
      return b.qrStreamEncodeFile(path, chunkBytes: bytes);
    });
    if (!mounted) return;
    if (res['ok'] != true) {
      setState(() => _qrEncoding = false);
      _showSnack('QR encode failed: ${res['error']}');
      return;
    }
    final stream = res['stream'] as Map<String, dynamic>;
    final frames = (stream['frames'] as List).cast<Map<String, dynamic>>();
    setState(() {
      _qrEncoding = false;
      _qrFrames = frames;
      _qrFileName = stream['file_name'] as String? ?? '';
      _qrCompressedBytes = (stream['wire_len'] as num?)?.toInt() ?? 0;
      _qrFrameIdx = 0;
      _qrLoopCount = 1;
      _qrPlaying = frames.isNotEmpty;
    });
    _restartQrTimer();
  }

  void _restartQrTimer() {
    _qrPlayTimer?.cancel();
    if (!_qrPlaying || _qrFrames.isEmpty) return;
    final ms = (1000 / _qrFps).round().clamp(40, 1000);
    _qrPlayTimer = Timer.periodic(Duration(milliseconds: ms), (_) {
      if (!mounted || !_qrPlaying || _qrFrames.isEmpty) return;
      setState(() {
        if (_qrFrameIdx + 1 >= _qrFrames.length) {
          _qrFrameIdx = 0;
          _qrLoopCount++;
        } else {
          _qrFrameIdx++;
        }
      });
    });
  }

  void _ingestQrFrame(String frame) {
    final trimmed = frame.trim();
    if (trimmed.isEmpty) return;
    final res = _bridge.qrStreamIngest(trimmed, _recvDirCtrl.text.trim());
    if (!mounted) return;
    setState(() => _qrIngestStatus = res);
    if (res['completed'] == true) {
      _showSnack('Optical QR transfer complete: ${res['saved_path']}');
    }
  }

  Future<void> _startNativeQrCamera() async {
    if (!(Platform.isAndroid || Platform.isIOS || Platform.isMacOS)) {
      _showSnack(
        'Live camera scanner is supported on Android, iOS, and macOS; paste or scan frames below.',
      );
      return;
    }
    await showDialog<void>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('Live QR Stream Camera'),
        content: SizedBox(
          width: 340,
          height: 360,
          child: Column(
            children: [
              Expanded(
                child: ClipRRect(
                  borderRadius: BorderRadius.circular(12),
                  child: MobileScanner(
                    onDetect: (capture) {
                      for (final barcode in capture.barcodes) {
                        final raw = barcode.rawValue;
                        if (raw != null && raw.startsWith('BQ1|')) {
                          _ingestQrFrame(raw);
                          if (_qrIngestStatus?['completed'] == true && ctx.mounted) {
                            Navigator.of(ctx).pop();
                          }
                        }
                      }
                    },
                  ),
                ),
              ),
              const SizedBox(height: 8),
              Text(
                _qrIngestStatus == null
                    ? 'Point camera at the animated QR stream...'
                    : 'Received ${_qrIngestStatus?['received_chunks'] ?? 0} / ${_qrIngestStatus?['total_chunks'] ?? 0} chunks',
              ),
            ],
          ),
        ),
        actions: [
          FilledButton(
            onPressed: () => Navigator.of(ctx).pop(),
            child: const Text('Close'),
          ),
        ],
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    final wide = MediaQuery.of(context).size.width >= 760;
    final pages = [
      _buildSendView(context),
      _buildReceiveView(context),
      _buildWebShareView(context),
      _buildQrStreamView(context),
      _buildNetworkAndSettingsView(context),
      _buildAboutCreatorView(context),
    ];

    return Scaffold(
      appBar: AppBar(
        title: Row(
          children: [
            ClipRRect(
              borderRadius: BorderRadius.circular(7),
              child: Image.asset(
                'assets/icon.png',
                width: 28,
                height: 28,
                errorBuilder: (_, __, ___) =>
                    const Icon(Icons.bolt_rounded, size: 24),
              ),
            ),
            const SizedBox(width: 10),
            const Text('BetterLocalSend',
                style: TextStyle(fontWeight: FontWeight.w700)),
            const SizedBox(width: 10),
            Container(
              padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 3),
              decoration: BoxDecoration(
                borderRadius: BorderRadius.circular(6),
                color: Theme.of(context)
                    .colorScheme
                    .primary
                    .withValues(alpha: 0.14),
              ),
              child: Text(
                'v0.2.0',
                style: TextStyle(
                  fontSize: 12,
                  fontWeight: FontWeight.w600,
                  color: Theme.of(context).colorScheme.primary,
                ),
              ),
            ),
          ],
        ),
        actions: [
          Padding(
            padding: const EdgeInsets.only(right: 6),
            child: ActionChip(
              avatar: _buildAvatarWidget(radius: 12),
              label: Text(
                _currentAlias,
                overflow: TextOverflow.ellipsis,
              ),
              tooltip: 'Edit profile name & photo',
              onPressed: _openProfileDialog,
            ),
          ),
          IconButton(
            tooltip: 'Refresh network & peers',
            onPressed: _refreshHealth,
            icon: const Icon(Icons.refresh_rounded),
          ),
          IconButton(
            tooltip: widget.isDark
                ? 'Switch to light theme'
                : 'Switch to dark theme',
            onPressed: widget.onToggleTheme,
            icon: Icon(widget.isDark
                ? Icons.light_mode_rounded
                : Icons.dark_mode_rounded),
          ),
          const SizedBox(width: 8),
        ],
      ),
      body: Row(
        children: [
          if (wide)
            NavigationRail(
              selectedIndex: _tabIndex,
              onDestinationSelected: (i) => setState(() => _tabIndex = i),
              labelType: NavigationRailLabelType.all,
              destinations: const [
                NavigationRailDestination(
                    icon: Icon(Icons.bolt_rounded), label: Text('Send')),
                NavigationRailDestination(
                    icon: Icon(Icons.download_rounded), label: Text('Receive')),
                NavigationRailDestination(
                    icon: Icon(Icons.language_rounded),
                    label: Text('Web Share')),
                NavigationRailDestination(
                    icon: Icon(Icons.qr_code_scanner_rounded),
                    label: Text('QR Stream')),
                NavigationRailDestination(
                    icon: Icon(Icons.tune_rounded), label: Text('Network')),
                NavigationRailDestination(
                    icon: Icon(Icons.person_rounded), label: Text('Creator')),
              ],
            ),
          Expanded(
            child: Column(
              children: [
                if (_health.vpnDetected || _health.warningMessage != null)
                  _buildVpnBanner(context),
                Expanded(
                  child: SingleChildScrollView(
                    padding: const EdgeInsets.all(20),
                    child: Center(
                      child: ConstrainedBox(
                        constraints: const BoxConstraints(maxWidth: 820),
                        child: pages[_tabIndex],
                      ),
                    ),
                  ),
                ),
              ],
            ),
          ),
        ],
      ),
      bottomNavigationBar: wide
          ? null
          : NavigationBar(
              selectedIndex: _tabIndex,
              onDestinationSelected: (i) => setState(() => _tabIndex = i),
              destinations: const [
                NavigationDestination(
                    icon: Icon(Icons.bolt_rounded), label: 'Send'),
                NavigationDestination(
                    icon: Icon(Icons.download_rounded), label: 'Receive'),
                NavigationDestination(
                    icon: Icon(Icons.language_rounded), label: 'Web Share'),
                NavigationDestination(
                    icon: Icon(Icons.qr_code_scanner_rounded),
                    label: 'QR Stream'),
                NavigationDestination(
                    icon: Icon(Icons.tune_rounded), label: 'Network'),
                NavigationDestination(
                    icon: Icon(Icons.person_rounded), label: 'Creator'),
              ],
            ),
    );
  }

  Widget _buildVpnBanner(BuildContext context) {
    final isVpn = _health.vpnDetected;
    final bg = isVpn
        ? const Color(0xFF451A03)
        : Theme.of(context).colorScheme.surfaceContainerHighest;
    final fg = isVpn
        ? const Color(0xFFFDE68A)
        : Theme.of(context).colorScheme.onSurface;
    return Container(
      width: double.infinity,
      padding: const EdgeInsets.symmetric(horizontal: 18, vertical: 12),
      color: bg,
      child: Row(
        children: [
          Icon(
            isVpn ? Icons.vpn_lock_rounded : Icons.wifi_off_rounded,
            color: fg,
          ),
          const SizedBox(width: 12),
          Expanded(
            child: Text(
              _health.warningMessage ?? 'VPN active.',
              style: TextStyle(
                  color: fg, fontSize: 13, fontWeight: FontWeight.w500),
            ),
          ),
          TextButton(
            onPressed: _refreshHealth,
            child: Text('Recheck',
                style: TextStyle(color: fg, fontWeight: FontWeight.w700)),
          ),
        ],
      ),
    );
  }

  Widget _buildSendView(BuildContext context) {
    final selectedCount = _queue.where((e) => e.selected).length;
    final queuedCount =
        _queue.where((e) => e.status == QueueItemStatus.queued).length;
    final pausedCount =
        _queue.where((e) => e.status == QueueItemStatus.paused).length;
    final doneCount =
        _queue.where((e) => e.status == QueueItemStatus.completed).length;

    return Column(
      crossAxisAlignment: CrossAxisAlignment.stretch,
      children: [
        Card(
          child: Padding(
            padding: const EdgeInsets.all(20),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Send Files',
                    style: Theme.of(context).textTheme.titleLarge),
                const SizedBox(height: 6),
                Text(
                  'Add files at any time—even mid-transfer. Pause or cancel individual files or selected batches.',
                  style: Theme.of(context).textTheme.bodyMedium?.copyWith(
                        color: Theme.of(context).colorScheme.onSurfaceVariant,
                      ),
                ),
                const SizedBox(height: 16),
                if (_favorites.isNotEmpty) ...[
                  Text('Favorite Targets',
                      style: Theme.of(context).textTheme.labelLarge),
                  const SizedBox(height: 6),
                  Wrap(
                    spacing: 8,
                    runSpacing: 8,
                    children: _favorites.map((addr) {
                      return InputChip(
                        avatar: const Icon(Icons.star_rounded, size: 16),
                        label: Text(addr),
                        onPressed: () => setState(() => _targetCtrl.text = addr),
                        onDeleted: () {
                          setState(() => _favorites.remove(addr));
                          _saveProfile();
                        },
                      );
                    }).toList(),
                  ),
                  const SizedBox(height: 12),
                ],
                Row(
                  mainAxisAlignment: MainAxisAlignment.spaceBetween,
                  children: [
                    Text('Devices on your Wi-Fi (${_peers.length})',
                        style: Theme.of(context).textTheme.labelLarge),
                    TextButton.icon(
                      onPressed: _scanningLan ? null : _fastScanLan,
                      icon: _scanningLan
                          ? const SizedBox(
                              width: 14,
                              height: 14,
                              child: CircularProgressIndicator(strokeWidth: 2),
                            )
                          : const Icon(Icons.radar_rounded, size: 18),
                      label: Text(_scanningLan ? 'Searching...' : 'Find Devices'),
                    ),
                  ],
                ),
                if (_peers.isEmpty)
                  Padding(
                    padding: const EdgeInsets.only(top: 6, bottom: 4),
                    child: Text(
                      'No device found yet. Make sure the other device is on the SAME Wi-Fi and its receiving is on, then tap Find Devices.',
                      style: Theme.of(context).textTheme.bodySmall?.copyWith(
                            color: Theme.of(context).colorScheme.onSurfaceVariant,
                          ),
                    ),
                  ),
                if (_peers.isNotEmpty) ...[
                  const SizedBox(height: 6),
                  Wrap(
                    spacing: 8,
                    runSpacing: 8,
                    children: _peers.map((p) {
                      final port = p['port'] ?? 53318;
                      final primary = '${p['ip']}:$port';
                      final allIps = (p['all_ips'] as List?)
                              ?.whereType<String>()
                              .where((ip) => ip.isNotEmpty)
                              .toList() ??
                          const <String>[];
                      final multiTarget = allIps.length > 1
                          ? allIps.map((ip) => '$ip:$port').join(', ')
                          : primary;
                      final dtype = (p['device_type'] as String? ?? '');
                      final isReceiving = p['receiving'] == true;
                      final isFav = _favorites.contains(primary);
                      return InputChip(
                        avatar: Stack(
                          clipBehavior: Clip.none,
                          children: [
                            Icon(_iconForDeviceType(dtype), size: 16),
                            if (isReceiving)
                              Positioned(
                                right: -2,
                                bottom: -2,
                                child: Container(
                                  width: 8,
                                  height: 8,
                                  decoration: const BoxDecoration(
                                    color: Colors.green,
                                    shape: BoxShape.circle,
                                  ),
                                ),
                              ),
                          ],
                        ),
                        label: Text(
                          '${p['alias']} ($dtype${isReceiving ? ' • Ready to Receive' : ''}${allIps.length > 1 ? ' • ${allIps.length} links' : ' • $primary'})',
                        ),
                        selected: _targetCtrl.text.trim() == multiTarget ||
                            _targetCtrl.text.trim() == primary,
                        onPressed: () =>
                            setState(() => _targetCtrl.text = multiTarget),
                        deleteIcon: Icon(
                          isFav ? Icons.star_rounded : Icons.star_border_rounded,
                          size: 16,
                        ),
                        deleteButtonTooltipMessage:
                            isFav ? 'Remove favorite' : 'Add to favorites',
                        onDeleted: () {
                          setState(() {
                            if (isFav) {
                              _favorites.remove(primary);
                            } else {
                              _favorites.add(primary);
                            }
                          });
                          _saveProfile();
                        },
                      );
                    }).toList(),
                  ),
                ],
                const SizedBox(height: 14),
                Row(
                  children: [
                    Expanded(
                      flex: 3,
                      child: TextField(
                        controller: _targetCtrl,
                        decoration: const InputDecoration(
                          labelText: 'Send to (pick a device above)',
                          helperText: 'Usually filled automatically when a device is found',
                          border: OutlineInputBorder(),
                          prefixIcon: Icon(Icons.devices_rounded),
                        ),
                      ),
                    ),
                    const SizedBox(width: 10),
                    Expanded(
                      flex: 2,
                      child: TextField(
                        controller: _sendPinCtrl,
                        obscureText: true,
                        decoration: const InputDecoration(
                          labelText: 'PIN (optional)',
                          border: OutlineInputBorder(),
                          prefixIcon: Icon(Icons.lock_outline_rounded),
                        ),
                      ),
                    ),
                    const SizedBox(width: 10),
                    SizedBox(
                      height: 54,
                      child: OutlinedButton.icon(
                        onPressed: _pingTarget,
                        icon: const Icon(Icons.network_ping_rounded),
                        label: const Text('Ping'),
                      ),
                    ),
                    const SizedBox(width: 8),
                    SizedBox(
                      height: 54,
                      child: FilledButton.tonalIcon(
                        onPressed: () =>
                            _addRecipient('Device', _targetCtrl.text.trim()),
                        icon: const Icon(Icons.person_add_alt_1_rounded),
                        label: const Text('Add'),
                      ),
                    ),
                  ],
                ),
                if (_pingStatus != null) ...[
                  const SizedBox(height: 6),
                  Text(_pingStatus!,
                      style: Theme.of(context).textTheme.bodySmall),
                ],
                const SizedBox(height: 14),
                TextField(
                  controller: _pathCtrl,
                  maxLines: 2,
                  minLines: 1,
                  decoration: const InputDecoration(
                    labelText: 'Files to send',
                    hintText: 'Use the Browse button below',
                    border: OutlineInputBorder(),
                    prefixIcon: Icon(Icons.folder_open_rounded),
                  ),
                ),
                const SizedBox(height: 10),
                SizedBox(
                  width: double.infinity,
                  height: 52,
                  child: FilledButton.icon(
                    onPressed: _queueRunning ? null : _sendFilesNow,
                    icon: const Icon(Icons.send_rounded, size: 20),
                    label: const Text('Send Files Now'),
                  ),
                ),
                const SizedBox(height: 8),
                Wrap(
                  spacing: 8,
                  runSpacing: 8,
                  children: [
                    FilledButton.tonalIcon(
                      onPressed: _browseAndQueueFiles,
                      icon: const Icon(Icons.file_open_rounded, size: 18),
                      label: const Text('Choose Files'),
                    ),
                    FilledButton.tonalIcon(
                      onPressed: _browseAndQueueFolder,
                      icon: const Icon(Icons.create_new_folder_rounded, size: 18),
                      label: const Text('Choose Folder'),
                    ),
                    FilledButton.tonalIcon(
                      onPressed: _openInstantQrShare,
                      icon: const Icon(Icons.qr_code_2_rounded, size: 18),
                      label: const Text('Share by QR Code'),
                    ),
                    OutlinedButton.icon(
                      onPressed: _enableBluetoothAssist,
                      icon: const Icon(Icons.bluetooth_searching_rounded, size: 18),
                      label: const Text('Enable Bluetooth Assist'),
                    ),
                  ],
                ),
                const SizedBox(height: 10),
                Row(
                  children: [
                    Expanded(
                      child: OutlinedButton.icon(
                        onPressed: _addPathsToQueue,
                        icon: const Icon(Icons.playlist_add_rounded),
                        label: Text(_queueRunning
                            ? 'Add More to Active Queue'
                            : 'Add to Queue'),
                      ),
                    ),
                    const SizedBox(width: 10),
                    Expanded(
                      child: FilledButton.icon(
                        onPressed: _queueRunning ? null : _startOrContinueQueue,
                        icon: _queueRunning
                            ? const SizedBox(
                                width: 16,
                                height: 16,
                                child:
                                    CircularProgressIndicator(strokeWidth: 2),
                              )
                            : const Icon(Icons.send_rounded),
                        label: Text(_queueRunning
                            ? 'Sending Queue...'
                            : 'Start / Resume Queue'),
                      ),
                    ),
                  ],
                ),
                const SizedBox(height: 14),
                Row(
                  mainAxisAlignment: MainAxisAlignment.spaceBetween,
                  children: [
                    Text('Speed channels: ${_streams.round()}x',
                        style: const TextStyle(fontWeight: FontWeight.w600)),
                    Text('4 to 32 channels',
                        style: Theme.of(context).textTheme.bodySmall),
                  ],
                ),
                Slider(
                  min: 4,
                  max: 32,
                  divisions: 7,
                  value: _streams,
                  label: '${_streams.round()} streams',
                  onChanged: (v) => setState(() => _streams = v),
                ),
                Row(
                  children: [
                    const Text('Block Size: ',
                        style: TextStyle(fontWeight: FontWeight.w600)),
                    const SizedBox(width: 8),
                    ChoiceChip(
                      label: const Text('4 MiB'),
                      selected: _chunkMb == 4,
                      onSelected: (_) => setState(() => _chunkMb = 4),
                    ),
                    const SizedBox(width: 6),
                    ChoiceChip(
                      label: const Text('8 MiB'),
                      selected: _chunkMb == 8,
                      onSelected: (_) => setState(() => _chunkMb = 8),
                    ),
                    const SizedBox(width: 6),
                    ChoiceChip(
                      label: const Text('16 MiB'),
                      selected: _chunkMb == 16,
                      onSelected: (_) => setState(() => _chunkMb = 16),
                    ),
                  ],
                ),
              ],
            ),
          ),
        ),
        const SizedBox(height: 16),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(18),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Row(
                  children: [
                    Expanded(
                      child: Text(
                        'Multi-Recipient Broadcast (${_recipients.length})',
                        style: const TextStyle(
                            fontWeight: FontWeight.w700, fontSize: 15),
                      ),
                    ),
                    if (_peers.isNotEmpty)
                      TextButton.icon(
                        onPressed: () {
                          final ready = _peers
                              .where((p) => p['receiving'] == true)
                              .toList();
                          final list = ready.isNotEmpty ? ready : _peers;
                          for (final p in list) {
                            final port = p['port'] ?? 53318;
                            _addRecipient(
                                '${p['alias'] ?? 'Peer'}', '${p['ip']}:$port');
                          }
                        },
                        icon: const Icon(Icons.group_add_rounded, size: 18),
                        label: Text(_peers.any((p) => p['receiving'] == true)
                            ? 'Add All Ready'
                            : 'Add All LAN'),
                      ),
                    if (_recipients.isNotEmpty)
                      FilledButton.icon(
                        onPressed: _broadcastRunning
                            ? null
                            : _startMultiRecipientBroadcast,
                        icon: _broadcastRunning
                            ? const SizedBox(
                                width: 14,
                                height: 14,
                                child:
                                    CircularProgressIndicator(strokeWidth: 2),
                              )
                            : const Icon(Icons.campaign_rounded, size: 18),
                        label: Text(
                            _broadcastRunning ? 'Broadcasting...' : 'Send to All'),
                      ),
                  ],
                ),
                const SizedBox(height: 6),
                SwitchListTile(
                  dense: true,
                  contentPadding: EdgeInsets.zero,
                  title: Text(_parallelBroadcast
                      ? 'Mode: Simultaneous (send to everyone at once)'
                      : 'Mode: Priority Order (send to top person first)'),
                  value: _parallelBroadcast,
                  onChanged: (v) => setState(() => _parallelBroadcast = v),
                ),
                if (_recipients.isEmpty)
                  Text(
                    'Tap "Add" next to Target(s) or "Add All LAN" to send files to multiple people simultaneously or in priority order.',
                    style: Theme.of(context).textTheme.bodySmall,
                  )
                else
                  ..._recipients.asMap().entries.map((entry) {
                    final idx = entry.key;
                    final r = entry.value;
                    final (stText, stColor) = switch (r.status) {
                      QueueItemStatus.queued => ('Waiting', Colors.blueGrey),
                      QueueItemStatus.sending => ('Sending...', Colors.orange),
                      QueueItemStatus.paused => ('Paused', Colors.amber),
                      QueueItemStatus.completed => ('Done', Colors.green),
                      QueueItemStatus.cancelled => ('Cancelled', Colors.grey),
                      QueueItemStatus.error =>
                        ('Error', Theme.of(context).colorScheme.error),
                    };
                    return Container(
                      margin: const EdgeInsets.only(top: 8),
                      padding: const EdgeInsets.all(10),
                      decoration: BoxDecoration(
                        borderRadius: BorderRadius.circular(12),
                        border:
                            Border.all(color: Theme.of(context).dividerColor),
                      ),
                      child: Column(
                        crossAxisAlignment: CrossAxisAlignment.start,
                        children: [
                          Row(
                            children: [
                              CircleAvatar(
                                radius: 12,
                                child: Text('${idx + 1}',
                                    style: const TextStyle(fontSize: 11)),
                              ),
                              const SizedBox(width: 8),
                              Expanded(
                                child: Column(
                                  crossAxisAlignment: CrossAxisAlignment.start,
                                  children: [
                                    Text('${r.alias} (${r.addr})',
                                        style: const TextStyle(
                                            fontWeight: FontWeight.w600),
                                        overflow: TextOverflow.ellipsis),
                                    if (r.summary != null)
                                      Text(r.summary!,
                                          style: Theme.of(context)
                                              .textTheme
                                              .bodySmall),
                                  ],
                                ),
                              ),
                              Container(
                                padding: const EdgeInsets.symmetric(
                                    horizontal: 8, vertical: 3),
                                decoration: BoxDecoration(
                                  borderRadius: BorderRadius.circular(8),
                                  color: stColor.withValues(alpha: 0.16),
                                ),
                                child: Text(stText,
                                    style: TextStyle(
                                        fontSize: 11,
                                        fontWeight: FontWeight.w700,
                                        color: stColor)),
                              ),
                              if (idx > 0)
                                IconButton(
                                  tooltip: 'Send First (Top Priority)',
                                  onPressed: () => _prioritizeRecipient(r),
                                  icon: const Icon(
                                      Icons.vertical_align_top_rounded,
                                      size: 20),
                                ),
                              if (r.status == QueueItemStatus.queued ||
                                  r.status == QueueItemStatus.sending)
                                IconButton(
                                  tooltip: 'Pause for this person',
                                  onPressed: () => _pauseRecipient(r),
                                  icon: const Icon(
                                      Icons.pause_circle_outline_rounded,
                                      size: 20),
                                ),
                              if (r.status == QueueItemStatus.paused ||
                                  r.status == QueueItemStatus.error)
                                IconButton(
                                  tooltip: 'Resume for this person',
                                  onPressed: () => _resumeRecipient(r),
                                  icon: const Icon(
                                      Icons.play_circle_outline_rounded,
                                      size: 20),
                                ),
                              if (r.status != QueueItemStatus.completed &&
                                  r.status != QueueItemStatus.cancelled)
                                IconButton(
                                  tooltip: 'Cancel for this person',
                                  onPressed: () => _cancelRecipient(r),
                                  icon:
                                      const Icon(Icons.cancel_outlined, size: 20),
                                ),
                              IconButton(
                                tooltip: 'Remove',
                                onPressed: () =>
                                    setState(() => _recipients.remove(r)),
                                icon: const Icon(Icons.close_rounded, size: 18),
                              ),
                            ],
                          ),
                          if (r.status == QueueItemStatus.sending) ...[
                            const SizedBox(height: 6),
                            LinearProgressIndicator(
                              value: r.progress > 0 ? r.progress : null,
                              minHeight: 4,
                              borderRadius: BorderRadius.circular(4),
                            ),
                          ],
                        ],
                      ),
                    );
                  }),
              ],
            ),
          ),
        ),
        const SizedBox(height: 16),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(18),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Row(
                  children: [
                    Expanded(
                      child: Text(
                        'Transfer Queue (${_queue.length})  •  Queued: $queuedCount  Paused: $pausedCount  Done: $doneCount',
                        style: const TextStyle(
                            fontWeight: FontWeight.w700, fontSize: 15),
                      ),
                    ),
                    if (_queue.isNotEmpty)
                      TextButton(
                        onPressed: () =>
                            _toggleSelectAll(selectedCount < _queue.length),
                        child: Text(selectedCount < _queue.length
                            ? 'Select All'
                            : 'Deselect All'),
                      ),
                    if (_queue.isNotEmpty)
                      TextButton(
                        onPressed: _clearFinished,
                        child: const Text('Clear Finished'),
                      ),
                  ],
                ),
                if (selectedCount > 0) ...[
                  const SizedBox(height: 8),
                  Wrap(
                    spacing: 8,
                    runSpacing: 8,
                    children: [
                      FilledButton.tonalIcon(
                        onPressed: () => _batchAction('pause'),
                        icon: const Icon(Icons.pause_rounded, size: 18),
                        label: Text('Pause Selected ($selectedCount)'),
                      ),
                      FilledButton.tonalIcon(
                        onPressed: () => _batchAction('resume'),
                        icon: const Icon(Icons.play_arrow_rounded, size: 18),
                        label: Text('Resume Selected ($selectedCount)'),
                      ),
                      FilledButton.tonalIcon(
                        onPressed: () => _batchAction('cancel'),
                        icon: const Icon(Icons.cancel_rounded, size: 18),
                        label: Text('Cancel Selected ($selectedCount)'),
                      ),
                    ],
                  ),
                ],
                const SizedBox(height: 10),
                if (_queue.isEmpty)
                  Text(
                    'Queue is empty. Add files above to send individually or in bulk.',
                    style: Theme.of(context).textTheme.bodyMedium?.copyWith(
                          color: Theme.of(context).colorScheme.onSurfaceVariant,
                        ),
                  )
                else
                  ..._queue.map((item) => _buildQueueItemRow(context, item)),
              ],
            ),
          ),
        ),
        const SizedBox(height: 16),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(18),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Live Clipboard Sync',
                    style: Theme.of(context).textTheme.titleMedium),
                const SizedBox(height: 8),
                Row(
                  children: [
                    Expanded(
                      child: TextField(
                        controller: _clipCtrl,
                        decoration: const InputDecoration(
                          labelText: 'Text to send (leave empty to use OS clipboard)',
                          border: OutlineInputBorder(),
                        ),
                      ),
                    ),
                    const SizedBox(width: 10),
                    SizedBox(
                      height: 54,
                      child: FilledButton.tonalIcon(
                        onPressed: _sendClipboard,
                        icon: const Icon(Icons.content_paste_go_rounded),
                        label: const Text('Sync'),
                      ),
                    ),
                  ],
                ),
              ],
            ),
          ),
        ),
      ],
    );
  }

  Widget _buildQueueItemRow(BuildContext context, TransferQueueItem item) {
    final (statusText, statusColor) = switch (item.status) {
      QueueItemStatus.queued => ('Queued', Colors.blueGrey),
      QueueItemStatus.sending => ('Sending...', Colors.orange),
      QueueItemStatus.paused => ('Paused', Colors.amber),
      QueueItemStatus.completed => ('Completed', Colors.green),
      QueueItemStatus.cancelled => ('Cancelled', Colors.grey),
      QueueItemStatus.error => ('Error', Theme.of(context).colorScheme.error),
    };

    return Container(
      margin: const EdgeInsets.only(bottom: 8),
      padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 8),
      decoration: BoxDecoration(
        borderRadius: BorderRadius.circular(12),
        border: Border.all(color: Theme.of(context).dividerColor),
      ),
      child: Row(
        children: [
          Checkbox(
            value: item.selected,
            onChanged: (v) => setState(() => item.selected = v ?? false),
          ),
          Icon(_iconForPath(item.path), size: 20),
          const SizedBox(width: 8),
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(item.name,
                    style: const TextStyle(fontWeight: FontWeight.w600),
                    overflow: TextOverflow.ellipsis),
                Text(
                  item.errorMessage ?? item.summary ?? item.path,
                  style: Theme.of(context).textTheme.bodySmall,
                  overflow: TextOverflow.ellipsis,
                ),
                if (item.status == QueueItemStatus.sending) ...[
                  const SizedBox(height: 5),
                  LinearProgressIndicator(
                    value: item.progress > 0 ? item.progress : null,
                    minHeight: 4,
                    borderRadius: BorderRadius.circular(4),
                  ),
                ],
              ],
            ),
          ),
          const SizedBox(width: 8),
          Container(
            padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 4),
            decoration: BoxDecoration(
              borderRadius: BorderRadius.circular(8),
              color: statusColor.withValues(alpha: 0.16),
            ),
            child: Text(statusText,
                style: TextStyle(
                    fontSize: 12,
                    fontWeight: FontWeight.w600,
                    color: statusColor)),
          ),
          if (item.status == QueueItemStatus.queued ||
              item.status == QueueItemStatus.sending)
            IconButton(
              tooltip: 'Pause / Stop this file',
              onPressed: () => _pauseItem(item),
              icon: const Icon(Icons.pause_circle_outline_rounded),
            ),
          if (item.status == QueueItemStatus.paused ||
              item.status == QueueItemStatus.error)
            IconButton(
              tooltip: 'Resume this file',
              onPressed: () => _resumeItem(item),
              icon: const Icon(Icons.play_circle_outline_rounded),
            ),
          if (item.status != QueueItemStatus.completed &&
              item.status != QueueItemStatus.cancelled)
            IconButton(
              tooltip: 'Cancel this file',
              onPressed: () => _cancelItem(item),
              icon: const Icon(Icons.cancel_outlined),
            ),
        ],
      ),
    );
  }

  Widget _buildReceiveView(BuildContext context) {
    final lanText =
        _health.lanIps.isEmpty ? 'No LAN IP detected' : _health.lanIps.join(', ');
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                Text('Receive Node',
                    style: Theme.of(context).textTheme.titleLarge),
                Chip(
                  label: Text(_receiverRunning ? 'Listening :53318' : 'Stopped'),
                  avatar: Icon(
                    _receiverRunning
                        ? Icons.check_circle_rounded
                        : Icons.pause_circle_rounded,
                    size: 18,
                  ),
                ),
              ],
            ),
            const SizedBox(height: 8),
            SelectableText('LAN IP(s): $lanText  •  Port: 53318'),
            const SizedBox(height: 16),
            TextField(
              controller: _aliasCtrl,
              decoration: const InputDecoration(
                labelText: 'Device Alias',
                border: OutlineInputBorder(),
              ),
            ),
            const SizedBox(height: 12),
            TextField(
              controller: _recvDirCtrl,
              decoration: const InputDecoration(
                labelText: 'Destination Folder',
                border: OutlineInputBorder(),
              ),
            ),
            const SizedBox(height: 12),
            TextField(
              controller: _recvPinCtrl,
              obscureText: true,
              onChanged: (_) => _syncReceiverPolicy(),
              decoration: const InputDecoration(
                labelText: 'Require PIN (optional security)',
                hintText: 'Leave empty for no PIN',
                border: OutlineInputBorder(),
                prefixIcon: Icon(Icons.lock_outline_rounded),
              ),
            ),
            const SizedBox(height: 12),
            DropdownButtonFormField<ConflictMode>(
              value: _conflictMode,
              decoration: const InputDecoration(
                labelText: 'Duplicate File Handling',
                border: OutlineInputBorder(),
              ),
              items: const [
                DropdownMenuItem(
                  value: ConflictMode.skipIfHashMatches,
                  child: Text('Skip if BLAKE3 hash matches (fastest)'),
                ),
                DropdownMenuItem(
                  value: ConflictMode.autoRename,
                  child: Text('Auto-rename incoming duplicates'),
                ),
                DropdownMenuItem(
                  value: ConflictMode.overwrite,
                  child: Text('Overwrite existing files'),
                ),
              ],
              onChanged: (v) {
                if (v != null) {
                  setState(() => _conflictMode = v);
                  _syncReceiverPolicy();
                }
              },
            ),
            const SizedBox(height: 8),
            SwitchListTile(
              title: const Text('Quick Save (auto-accept incoming)'),
              subtitle: const Text('When off, shows Accept/Decline popup'),
              value: _quickSave,
              onChanged: (v) {
                setState(() => _quickSave = v);
                _syncReceiverPolicy();
              },
            ),
            SwitchListTile(
              title: const Text('Quick Save for Favorites only'),
              value: _favoritesOnly,
              onChanged: (v) => setState(() => _favoritesOnly = v),
            ),
            SwitchListTile(
              title: const Text('Auto-finish completed transfers'),
              value: _autoFinish,
              onChanged: (v) => setState(() => _autoFinish = v),
            ),
            SwitchListTile(
              title: const Text('Keep screen awake during transfers'),
              subtitle: const Text('Prevents OS sleep & mobile socket drops'),
              value: _keepAwake,
              onChanged: (v) {
                setState(() => _keepAwake = v);
                _applyKeepAwake(v);
              },
            ),
            SwitchListTile(
              title: const Text('Adaptive Zstd compression'),
              subtitle: const Text('Compresses text/logs, skips mp4/zip/jpg'),
              value: _adaptiveCompression,
              onChanged: (v) => setState(() => _adaptiveCompression = v),
            ),
            SwitchListTile(
              title: const Text('Sound notification on queue finish'),
              value: _soundOnComplete,
              onChanged: (v) => setState(() => _soundOnComplete = v),
            ),
            const SizedBox(height: 12),
            SizedBox(
              width: double.infinity,
              height: 48,
              child: FilledButton.icon(
                onPressed: _receiverRunning ? null : _startReceiver,
                icon: const Icon(Icons.play_arrow_rounded),
                label: Text(
                    _receiverRunning ? 'Ready to receive' : 'Turn on receiving'),
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildWebShareView(BuildContext context) {
    final hostIp =
        _health.lanIps.isNotEmpty ? _health.lanIps.first : '127.0.0.1';
    final url = 'http://$hostIp:18080';
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text('Transfer via Browser (no app needed)',
                style: Theme.of(context).textTheme.titleLarge),
            const SizedBox(height: 6),
            const Text(
                'Open this address in any browser on your Wi-Fi to send files here or download from here. Works on iPhone, Android, Windows and Mac with nothing installed.'),
            const SizedBox(height: 16),
            TextField(
              controller: _webShareDirCtrl,
              decoration: const InputDecoration(
                labelText: 'Shared & Upload Folder',
                border: OutlineInputBorder(),
              ),
            ),
            const SizedBox(height: 16),
            Row(
              children: [
                Expanded(
                  child: SelectableText(
                    url,
                    style: const TextStyle(
                        fontFamily: 'monospace',
                        fontSize: 16,
                        fontWeight: FontWeight.w600),
                  ),
                ),
                IconButton(
                  tooltip: 'Copy URL',
                  onPressed: () {
                    Clipboard.setData(ClipboardData(text: url));
                    _showSnack('Web Share URL copied');
                  },
                  icon: const Icon(Icons.copy_rounded),
                ),
              ],
            ),
            const SizedBox(height: 16),
            Builder(
              builder: (context) {
                final qr = _bridge.qrMatrix(url);
                final size = (qr['size'] as num?)?.toInt() ?? 0;
                final mods = (qr['modules'] as List?)?.cast<int>() ?? const [];
                if (size <= 0 || mods.length != size * size) {
                  return const SizedBox.shrink();
                }
                return Center(
                  child: Container(
                    padding: const EdgeInsets.all(12),
                    decoration: BoxDecoration(
                      color: Colors.white,
                      borderRadius: BorderRadius.circular(12),
                    ),
                    child: CustomPaint(
                      size: const Size(160, 160),
                      painter: _QrPainter(size: size, modules: mods),
                    ),
                  ),
                );
              },
            ),
            const SizedBox(height: 16),
            SizedBox(
              width: double.infinity,
              height: 48,
              child: FilledButton.icon(
                onPressed: _webShareRunning ? null : _startWebShare,
                icon: const Icon(Icons.public_rounded),
                label: Text(_webShareRunning
                    ? 'Browser transfer is ON'
                    : 'Start Browser Transfer'),
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildQrStreamView(BuildContext context) {
    final currentFrame = (_qrFrames.isNotEmpty && _qrFrameIdx < _qrFrames.length)
        ? _qrFrames[_qrFrameIdx]
        : null;
    final qrSize = (currentFrame?['size'] as num?)?.toInt() ?? 0;
    final qrMods =
        (currentFrame?['modules'] as List?)?.cast<int>() ?? const <int>[];
    final sendProgress = _qrFrames.isEmpty
        ? 0.0
        : ((_qrFrameIdx + 1) / _qrFrames.length).clamp(0.0, 1.0);

    final rxOk = _qrIngestStatus?['ok'] == true;
    final rxGot = (_qrIngestStatus?['received_chunks'] as num?)?.toInt() ?? 0;
    final rxTot = (_qrIngestStatus?['total_chunks'] as num?)?.toInt() ?? 0;
    final rxPct = ((_qrIngestStatus?['percent'] as num?) ?? 0).toDouble();
    final rxName = _qrIngestStatus?['file_name'] as String? ?? '';
    final rxSaved = _qrIngestStatus?['saved_path'] as String?;

    return Column(
      crossAxisAlignment: CrossAxisAlignment.stretch,
      children: [
        Card(
          child: Padding(
            padding: const EdgeInsets.all(20),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Optical Animated QR Stream (Air-Gapped Camera Send)',
                    style: Theme.of(context).textTheme.titleLarge),
                const SizedBox(height: 6),
                Text(
                  'Splits any file with Zstd + BLAKE3 into rapid cycling QR frames so another phone can receive it purely via camera—no Wi-Fi or cable needed.',
                  style: Theme.of(context).textTheme.bodyMedium?.copyWith(
                        color: Theme.of(context).colorScheme.onSurfaceVariant,
                      ),
                ),
                const SizedBox(height: 16),
                Row(
                  children: [
                    Expanded(
                      child: TextField(
                        controller: _qrSourceCtrl,
                        decoration: const InputDecoration(
                          labelText: 'File Path to Stream via QR',
                          border: OutlineInputBorder(),
                          prefixIcon: Icon(Icons.insert_drive_file_rounded),
                        ),
                      ),
                    ),
                    const SizedBox(width: 8),
                    SizedBox(
                      height: 54,
                      child: FilledButton.tonalIcon(
                        onPressed: () async {
                          if (Platform.isAndroid || Platform.isIOS) {
                            await _openMobileFilePicker(directoriesOnly: false);
                            if (_queue.isNotEmpty) {
                              setState(() => _qrSourceCtrl.text = _queue.last.path);
                            }
                          } else {
                            final picked = await _pickPathsNative(
                                multiple: false, directoriesOnly: false);
                            if (picked.isNotEmpty) {
                              setState(() => _qrSourceCtrl.text = picked.first);
                            }
                          }
                        },
                        icon: const Icon(Icons.folder_open_rounded),
                        label: const Text('Pick'),
                      ),
                    ),
                  ],
                ),
                const SizedBox(height: 12),
                Wrap(
                  spacing: 12,
                  runSpacing: 8,
                  crossAxisAlignment: WrapCrossAlignment.center,
                  children: [
                    const Text('Speed (FPS):',
                        style: TextStyle(fontWeight: FontWeight.w600)),
                    for (final fps in [5, 10, 15])
                      ChoiceChip(
                        label: Text('$fps FPS'),
                        selected: _qrFps == fps,
                        onSelected: (_) {
                          setState(() => _qrFps = fps);
                          _restartQrTimer();
                        },
                      ),
                    const SizedBox(width: 8),
                    const Text('Chunk:',
                        style: TextStyle(fontWeight: FontWeight.w600)),
                    for (final b in [240, 420, 680])
                      ChoiceChip(
                        label: Text('${b}B'),
                        selected: _qrChunkBytes == b,
                        onSelected: (_) => setState(() => _qrChunkBytes = b),
                      ),
                  ],
                ),
                const SizedBox(height: 14),
                SizedBox(
                  width: double.infinity,
                  height: 48,
                  child: FilledButton.icon(
                    onPressed: _qrEncoding ? null : _startQrStreamSend,
                    icon: _qrEncoding
                        ? const SizedBox(
                            width: 16,
                            height: 16,
                            child: CircularProgressIndicator(strokeWidth: 2),
                          )
                        : const Icon(Icons.qr_code_2_rounded),
                    label: Text(_qrEncoding
                        ? 'Compressing & Encoding QR Frames...'
                        : 'Generate & Start Animated QR'),
                  ),
                ),
                if (_qrFrames.isNotEmpty) ...[
                  const SizedBox(height: 18),
                  Center(
                    child: qrSize > 0 && qrMods.length == qrSize * qrSize
                        ? Container(
                            padding: const EdgeInsets.all(14),
                            decoration: BoxDecoration(
                              color: Colors.white,
                              borderRadius: BorderRadius.circular(14),
                            ),
                            child: CustomPaint(
                              size: const Size(240, 240),
                              painter: _QrPainter(size: qrSize, modules: qrMods),
                            ),
                          )
                        : const Text('QR frame too large; lower chunk bytes.'),
                  ),
                  const SizedBox(height: 12),
                  LinearProgressIndicator(
                    value: sendProgress,
                    minHeight: 6,
                    borderRadius: BorderRadius.circular(4),
                  ),
                  const SizedBox(height: 8),
                  Text(
                    'File: $_qrFileName (${(_qrCompressedBytes / 1024).toStringAsFixed(1)} KB compressed) • Chunk ${_qrFrameIdx + 1} / ${_qrFrames.length} • Loop #$_qrLoopCount • $_qrFps FPS',
                    style: Theme.of(context).textTheme.bodySmall,
                  ),
                  const SizedBox(height: 10),
                  Wrap(
                    spacing: 8,
                    children: [
                      FilledButton.tonalIcon(
                        onPressed: () {
                          setState(() => _qrPlaying = !_qrPlaying);
                          _restartQrTimer();
                        },
                        icon: Icon(
                            _qrPlaying ? Icons.pause_rounded : Icons.play_arrow_rounded),
                        label: Text(_qrPlaying ? 'Pause' : 'Resume'),
                      ),
                      OutlinedButton.icon(
                        onPressed: () {
                          setState(() {
                            _qrPlaying = false;
                            _qrFrameIdx = (_qrFrameIdx - 1 + _qrFrames.length) %
                                _qrFrames.length;
                          });
                          _qrPlayTimer?.cancel();
                        },
                        icon: const Icon(Icons.skip_previous_rounded),
                        label: const Text('Prev'),
                      ),
                      OutlinedButton.icon(
                        onPressed: () {
                          setState(() {
                            _qrPlaying = false;
                            _qrFrameIdx = (_qrFrameIdx + 1) % _qrFrames.length;
                          });
                          _qrPlayTimer?.cancel();
                        },
                        icon: const Icon(Icons.skip_next_rounded),
                        label: const Text('Next'),
                      ),
                    ],
                  ),
                ],
              ],
            ),
          ),
        ),
        const SizedBox(height: 16),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(20),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Receive via Camera / Scanned QR Frames',
                    style: Theme.of(context).textTheme.titleMedium),
                const SizedBox(height: 8),
                Row(
                  children: [
                    FilledButton.tonalIcon(
                      onPressed: _startNativeQrCamera,
                      icon: const Icon(Icons.camera_alt_rounded),
                      label: const Text('Open Camera Scanner'),
                    ),
                    const SizedBox(width: 10),
                    Expanded(
                      child: Text(
                        'Listens to camera scanner & reconstructs file automatically.',
                        style: Theme.of(context).textTheme.bodySmall,
                      ),
                    ),
                  ],
                ),
                const SizedBox(height: 12),
                Row(
                  children: [
                    Expanded(
                      child: TextField(
                        controller: _qrIngestCtrl,
                        onSubmitted: (val) {
                          _ingestQrFrame(val);
                          _qrIngestCtrl.clear();
                        },
                        decoration: const InputDecoration(
                          labelText: 'Scanned BQ1 Frame Input (Camera / Scanner)',
                          border: OutlineInputBorder(),
                        ),
                      ),
                    ),
                    const SizedBox(width: 8),
                    SizedBox(
                      height: 54,
                      child: FilledButton(
                        onPressed: () {
                          _ingestQrFrame(_qrIngestCtrl.text);
                          _qrIngestCtrl.clear();
                        },
                        child: const Text('Ingest'),
                      ),
                    ),
                  ],
                ),
                if (_qrIngestStatus != null) ...[
                  const SizedBox(height: 12),
                  LinearProgressIndicator(
                    value: (rxPct / 100.0).clamp(0.0, 1.0),
                    minHeight: 6,
                    borderRadius: BorderRadius.circular(4),
                  ),
                  const SizedBox(height: 6),
                  Text(
                    rxOk
                        ? (rxSaved != null
                            ? 'Completed & BLAKE3 Verified: $rxSaved'
                            : 'Receiving $rxName: $rxGot / $rxTot chunks (${rxPct.toStringAsFixed(1)}%)')
                        : 'Error: ${_qrIngestStatus?['error']}',
                  ),
                ],
              ],
            ),
          ),
        ),
      ],
    );
  }

  Widget _buildNetworkAndSettingsView(BuildContext context) {
    return Column(
      crossAxisAlignment: CrossAxisAlignment.stretch,
      children: [
        Card(
          child: Padding(
            padding: const EdgeInsets.all(20),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Engine & Network Diagnostics',
                    style: Theme.of(context).textTheme.titleLarge),
                const SizedBox(height: 12),
                ListTile(
                  leading: const Icon(Icons.memory_rounded),
                  title: const Text('Rust Core Engine'),
                  subtitle: Text(
                      '$_engineVersion (FFI loaded: ${_bridge.isLoaded})'),
                ),
                ListTile(
                  leading: Icon(_health.vpnDetected
                      ? Icons.vpn_lock_rounded
                      : Icons.verified_user_rounded),
                  title: Text(_health.vpnDetected
                      ? 'VPN Tunnel Active'
                      : 'No VPN Interference Detected'),
                  subtitle: Text(
                    _health.vpnDetected
                        ? 'Detected interfaces: ${_health.vpnInterfaces.join(', ')}'
                        : 'Direct LAN routing is clear for maximum throughput.',
                  ),
                ),
                ListTile(
                  leading: const Icon(Icons.lan_rounded),
                  title: const Text('Physical LAN Interfaces'),
                  subtitle: Text(_health.lanIps.isEmpty
                      ? 'None found'
                      : _health.lanIps.join(', ')),
                ),
              ],
            ),
          ),
        ),
        const SizedBox(height: 16),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(20),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Transfer History (${_history.length})',
                    style: Theme.of(context).textTheme.titleMedium),
                const SizedBox(height: 8),
                if (_history.isEmpty)
                  const Text('No transfers recorded in this session yet.')
                else
                  ..._history.take(15).map(
                        (h) => ListTile(
                          dense: true,
                          leading: const Icon(Icons.history_rounded),
                          title: Text('${h.fileName} → ${h.target}'),
                          subtitle: Text(
                              '${h.status.name.toUpperCase()} • ${h.detail}'),
                        ),
                      ),
              ],
            ),
          ),
        ),
        const SizedBox(height: 16),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(20),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Speed Optimization Tips',
                    style: Theme.of(context).textTheme.titleMedium),
                const SizedBox(height: 8),
                const ListTile(
                  dense: true,
                  leading: Icon(Icons.wifi_rounded),
                  title: Text('Use 5GHz / Wi-Fi 6 or Ethernet'),
                  subtitle: Text('Avoids 2.4GHz congestion; keeps both devices on the same LAN subnet.'),
                ),
                const ListTile(
                  dense: true,
                  leading: Icon(Icons.vpn_key_off_rounded),
                  title: Text('Disable VPN or enable LAN Bypass'),
                  subtitle: Text('VPN tunnels throttle LAN throughput and block multicast discovery.'),
                ),
                const ListTile(
                  dense: true,
                  leading: Icon(Icons.speed_rounded),
                  title: Text('Tune Parallel Streams (12x–24x)'),
                  subtitle: Text('Use 12–16 streams on Wi-Fi and 24–32 on Gigabit Ethernet for large files.'),
                ),
                const ListTile(
                  dense: true,
                  leading: Icon(Icons.android_rounded),
                  title: Text('Send Folders & Apps directly'),
                  subtitle: Text('Small files are batched automatically and .apk/.ipa/.mp4/.zip skip Zstd CPU overhead.'),
                ),
              ],
            ),
          ),
        ),
      ],
    );
  }

  IconData _iconForDeviceType(String deviceType) {
    return switch (deviceType) {
      'Android' => Icons.phone_android_rounded,
      'Ios' => Icons.phone_iphone_rounded,
      'Windows' => Icons.desktop_windows_rounded,
      'MacOs' => Icons.laptop_mac_rounded,
      'Linux' => Icons.computer_rounded,
      _ => Icons.devices_rounded,
    };
  }

  IconData _iconForPath(String path) {
    final lower = path.toLowerCase();
    if (lower.endsWith('.apk') ||
        lower.endsWith('.aab') ||
        lower.endsWith('.xapk') ||
        lower.endsWith('.apkm') ||
        lower.endsWith('.apks') ||
        lower.endsWith('.ipa')) {
      return Icons.android_rounded;
    }
    if (lower.endsWith('.mp4') ||
        lower.endsWith('.mov') ||
        lower.endsWith('.mkv') ||
        lower.endsWith('.avi')) {
      return Icons.movie_rounded;
    }
    if (lower.endsWith('.jpg') ||
        lower.endsWith('.jpeg') ||
        lower.endsWith('.png') ||
        lower.endsWith('.webp') ||
        lower.endsWith('.heic')) {
      return Icons.image_rounded;
    }
    if (lower.endsWith('.zip') ||
        lower.endsWith('.7z') ||
        lower.endsWith('.rar') ||
        lower.endsWith('.tar') ||
        lower.endsWith('.gz')) {
      return Icons.archive_rounded;
    }
    return Icons.insert_drive_file_rounded;
  }

  Widget _buildAboutCreatorView(BuildContext context) {
    final socials = [
      (
        'Twitter / X',
        'https://x.com/m4tinbeigi',
        Icons.alternate_email_rounded,
      ),
      (
        'Instagram',
        'https://instagram.com/m4tinbeigi',
        Icons.photo_camera_rounded,
      ),
      (
        'Telegram',
        'https://t.me/m4tinbeigi',
        Icons.send_rounded,
      ),
      (
        'LinkedIn',
        'https://linkedin.com/in/matinbeigi-official',
        Icons.work_outline_rounded,
      ),
      (
        'GitHub',
        'https://github.com/m4tinbeigi-official',
        Icons.code_rounded,
      ),
    ];

    return Column(
      crossAxisAlignment: CrossAxisAlignment.stretch,
      children: [
        Card(
          child: Padding(
            padding: const EdgeInsets.all(24),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Row(
                  children: [
                    CircleAvatar(
                      radius: 30,
                      backgroundColor: Theme.of(context)
                          .colorScheme
                          .primary
                          .withValues(alpha: 0.16),
                      child: Icon(
                        Icons.person_rounded,
                        size: 32,
                        color: Theme.of(context).colorScheme.primary,
                      ),
                    ),
                    const SizedBox(width: 16),
                    Expanded(
                      child: Column(
                        crossAxisAlignment: CrossAxisAlignment.start,
                        children: [
                          Text(
                            'ریک سانچز (Rick Sanchez)',
                            style: Theme.of(context)
                                .textTheme
                                .headlineSmall
                                ?.copyWith(fontWeight: FontWeight.w700),
                          ),
                          const SizedBox(height: 4),
                          Text(
                            'سازنده و توسعه‌دهنده BetterLocalSend',
                            style: Theme.of(context)
                                .textTheme
                                .bodyMedium
                                ?.copyWith(
                                  color: Theme.of(context)
                                      .colorScheme
                                      .onSurfaceVariant,
                                ),
                          ),
                        ],
                      ),
                    ),
                  ],
                ),
                const SizedBox(height: 20),
                const Divider(),
                const SizedBox(height: 12),
                Text(
                  'راه‌های ارتباطی و شبکه‌های اجتماعی',
                  style: Theme.of(context).textTheme.titleMedium,
                ),
                const SizedBox(height: 10),
                ...socials.map(
                  (s) => ListTile(
                    leading: Icon(s.$3),
                    title: Text(s.$1),
                    subtitle: Text(s.$2),
                    trailing: Row(
                      mainAxisSize: MainAxisSize.min,
                      children: [
                        IconButton(
                          tooltip: 'Copy link',
                          onPressed: () {
                            Clipboard.setData(ClipboardData(text: s.$2));
                            _showSnack('${s.$1} link copied');
                          },
                          icon: const Icon(Icons.copy_rounded),
                        ),
                        FilledButton.tonal(
                          onPressed: () => _openExternalUrl(s.$2),
                          child: const Text('Open'),
                        ),
                      ],
                    ),
                  ),
                ),
              ],
            ),
          ),
        ),
        const SizedBox(height: 16),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(20),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  'مشکلات برطرف‌شده نسبت به LocalSend',
                  style: Theme.of(context).textTheme.titleMedium,
                ),
                const SizedBox(height: 10),
                const ListTile(
                  dense: true,
                  leading: Icon(Icons.check_circle_outline_rounded),
                  title: Text('توقف و ادامه (Pause/Resume) با فایل .bls-part'),
                  subtitle: Text('قطع شدن انتقال یا قفل شدن صفحه باعث از دست رفتن پیشرفت نمی‌شود.'),
                ),
                const ListTile(
                  dense: true,
                  leading: Icon(Icons.check_circle_outline_rounded),
                  title: Text('صف پویا در ارسال تعداد بالا'),
                  subtitle: Text('امکان افزودن فایل جدید حین ارسال و توقف یا لغو تکی و دسته‌ای فایل‌ها.'),
                ),
                const ListTile(
                  dense: true,
                  leading: Icon(Icons.check_circle_outline_rounded),
                  title: Text('رفع مشکل عدم شناسایی دستگاه‌ها (VPN & Multicast)'),
                  subtitle: Text('اتصال مستقیم به کارت شبکه فیزیکی LAN و هشدار تداخل VPN + تست Ping.'),
                ),
                const ListTile(
                  dense: true,
                  leading: Icon(Icons.check_circle_outline_rounded),
                  title: Text('سرعت بالا در هزاران فایل کوچک و فایل‌های حجیم'),
                  subtitle: Text('ارسال دسته‌ای فایل‌های کوچک در یک استریم + چندکاناله بودن فایل‌های بزرگ.'),
                ),
              ],
            ),
          ),
        ),
      ],
    );
  }
}

class _QrPainter extends CustomPainter {
  _QrPainter({required this.size, required this.modules});

  final int size;
  final List<int> modules;

  @override
  void paint(Canvas canvas, Size canvasSize) {
    final paint = Paint()..color = Colors.black;
    final cell = canvasSize.width / size;
    for (var y = 0; y < size; y++) {
      for (var x = 0; x < size; x++) {
        if (modules[y * size + x] == 1) {
          canvas.drawRect(
            Rect.fromLTWH(x * cell, y * cell, cell + 0.3, cell + 0.3),
            paint,
          );
        }
      }
    }
  }

  @override
  bool shouldRepaint(covariant _QrPainter oldDelegate) =>
      oldDelegate.size != size || oldDelegate.modules != modules;
}
