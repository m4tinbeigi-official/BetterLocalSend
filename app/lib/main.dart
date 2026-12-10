import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:isolate';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'bridge/bls_bridge.dart';

void main() {
  runApp(const BetterLocalSendApp());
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
      _themeMode = _themeMode == ThemeMode.dark ? ThemeMode.light : ThemeMode.dark;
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
  final _aliasCtrl = TextEditingController(text: Platform.localHostname);
  final _recvDirCtrl = TextEditingController(text: _defaultDownloadsDir());

  // Send state
  final _targetCtrl = TextEditingController(text: '192.168.1.50:53318');
  final _pathCtrl = TextEditingController();
  double _streams = 12;
  bool _sending = false;
  Map<String, dynamic>? _lastSendResult;

  // Web Share state
  bool _webShareRunning = false;
  final _webShareDirCtrl = TextEditingController(text: _defaultDownloadsDir());

  Timer? _healthTimer;

  static String _defaultDownloadsDir() {
    final home = Platform.environment['HOME'] ?? Platform.environment['USERPROFILE'] ?? '.';
    return '$home${Platform.pathSeparator}Downloads${Platform.pathSeparator}BetterLocalSend';
  }

  @override
  void initState() {
    super.initState();
    _bridge = BlsEngineBridge.tryOpen();
    _engineVersion = _bridge.engineVersion();
    _health = _bridge.networkHealth();
    _healthTimer = Timer.periodic(const Duration(seconds: 6), (_) => _refreshHealth());
  }

  @override
  void dispose() {
    _healthTimer?.cancel();
    _aliasCtrl.dispose();
    _recvDirCtrl.dispose();
    _targetCtrl.dispose();
    _pathCtrl.dispose();
    _webShareDirCtrl.dispose();
    super.dispose();
  }

  void _refreshHealth() {
    if (!mounted) return;
    setState(() {
      _health = _bridge.networkHealth();
    });
  }

  void _startReceiver() {
    final code = _bridge.startReceiver(
      '0.0.0.0:53318',
      _recvDirCtrl.text.trim(),
      _aliasCtrl.text.trim().isEmpty ? 'BetterLocalSend' : _aliasCtrl.text.trim(),
    );
    setState(() {
      _receiverRunning = code == 0;
    });
    ScaffoldMessenger.of(context).showSnackBar(
      SnackBar(
        content: Text(
          code == 0
              ? 'Receiver listening on port 53318 (12+ parallel streams ready)'
              : 'Could not start receiver (FFI code $code)',
        ),
      ),
    );
  }

  void _startWebShare() {
    final dir = _webShareDirCtrl.text.trim();
    final code = _bridge.startWebShare('0.0.0.0:8080', dir, dir);
    setState(() {
      _webShareRunning = code == 0;
    });
  }

  Future<void> _sendNow() async {
    final addr = _targetCtrl.text.trim();
    final path = _pathCtrl.text.trim();
    if (addr.isEmpty || path.isEmpty) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Enter target IP:port and a file or folder path.')),
      );
      return;
    }
    setState(() {
      _sending = true;
      _lastSendResult = null;
    });
    final streams = _streams.round();
    final raw = await Isolate.run(() {
      final b = BlsEngineBridge.tryOpen();
      return b.sendPathBlocking(addr, path, streams: streams);
    });
    if (!mounted) return;
    setState(() {
      _sending = false;
      _lastSendResult = jsonDecode(raw) as Map<String, dynamic>;
    });
  }

  @override
  Widget build(BuildContext context) {
    final wide = MediaQuery.of(context).size.width >= 760;
    final pages = [
      _buildSendView(context),
      _buildReceiveView(context),
      _buildWebShareView(context),
      _buildNetworkAndSettingsView(context),
    ];

    return Scaffold(
      appBar: AppBar(
        title: Row(
          children: [
            const Text('BetterLocalSend', style: TextStyle(fontWeight: FontWeight.w700)),
            const SizedBox(width: 10),
            Container(
              padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 3),
              decoration: BoxDecoration(
                borderRadius: BorderRadius.circular(6),
                color: Theme.of(context).colorScheme.primary.withValues(alpha: 0.14),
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
          IconButton(
            tooltip: 'Refresh network & VPN check',
            onPressed: _refreshHealth,
            icon: const Icon(Icons.refresh_rounded),
          ),
          IconButton(
            tooltip: widget.isDark ? 'Switch to light theme' : 'Switch to dark theme',
            onPressed: widget.onToggleTheme,
            icon: Icon(widget.isDark ? Icons.light_mode_rounded : Icons.dark_mode_rounded),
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
                NavigationRailDestination(icon: Icon(Icons.bolt_rounded), label: Text('Send')),
                NavigationRailDestination(icon: Icon(Icons.download_rounded), label: Text('Receive')),
                NavigationRailDestination(icon: Icon(Icons.language_rounded), label: Text('Web Share')),
                NavigationRailDestination(icon: Icon(Icons.tune_rounded), label: Text('Network')),
              ],
            ),
          Expanded(
            child: Column(
              children: [
                if (_health.vpnDetected || _health.warningMessage != null) _buildVpnBanner(context),
                Expanded(
                  child: SingleChildScrollView(
                    padding: const EdgeInsets.all(20),
                    child: Center(
                      child: ConstrainedBox(
                        constraints: const BoxConstraints(maxWidth: 780),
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
                NavigationDestination(icon: Icon(Icons.bolt_rounded), label: 'Send'),
                NavigationDestination(icon: Icon(Icons.download_rounded), label: 'Receive'),
                NavigationDestination(icon: Icon(Icons.language_rounded), label: 'Web Share'),
                NavigationDestination(icon: Icon(Icons.tune_rounded), label: 'Network'),
              ],
            ),
    );
  }

  Widget _buildVpnBanner(BuildContext context) {
    final isVpn = _health.vpnDetected;
    final bg = isVpn ? const Color(0xFF451A03) : Theme.of(context).colorScheme.surfaceContainerHighest;
    final fg = isVpn ? const Color(0xFFFDE68A) : Theme.of(context).colorScheme.onSurface;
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
              style: TextStyle(color: fg, fontSize: 13, fontWeight: FontWeight.w500),
            ),
          ),
          TextButton(
            onPressed: _refreshHealth,
            child: Text('Recheck', style: TextStyle(color: fg, fontWeight: FontWeight.w700)),
          ),
        ],
      ),
    );
  }

  Widget _buildSendView(BuildContext context) {
    return Column(
      crossAxisAlignment: CrossAxisAlignment.stretch,
      children: [
        Card(
          child: Padding(
            padding: const EdgeInsets.all(20),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('High-Speed Multi-Stream Send', style: Theme.of(context).textTheme.titleLarge),
                const SizedBox(height: 6),
                Text(
                  'Splits large files into 4 MiB chunks across parallel TCP streams, batches small files into one stream, and uses adaptive Zstd + BLAKE3.',
                  style: Theme.of(context).textTheme.bodyMedium?.copyWith(
                        color: Theme.of(context).colorScheme.onSurfaceVariant,
                      ),
                ),
                const SizedBox(height: 20),
                TextField(
                  controller: _targetCtrl,
                  decoration: const InputDecoration(
                    labelText: 'Target Device (IP:Port)',
                    border: OutlineInputBorder(),
                    prefixIcon: Icon(Icons.devices_rounded),
                  ),
                ),
                const SizedBox(height: 14),
                TextField(
                  controller: _pathCtrl,
                  decoration: const InputDecoration(
                    labelText: 'File or Folder Path',
                    hintText: '/Users/you/Movies/clip.mp4',
                    border: OutlineInputBorder(),
                    prefixIcon: Icon(Icons.folder_open_rounded),
                  ),
                ),
                const SizedBox(height: 16),
                Row(
                  mainAxisAlignment: MainAxisAlignment.spaceBetween,
                  children: [
                    Text('Parallel Streams: ${_streams.round()}x',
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
                const SizedBox(height: 12),
                SizedBox(
                  width: double.infinity,
                  height: 48,
                  child: FilledButton.icon(
                    onPressed: _sending ? null : _sendNow,
                    icon: _sending
                        ? const SizedBox(
                            width: 18,
                            height: 18,
                            child: CircularProgressIndicator(strokeWidth: 2),
                          )
                        : const Icon(Icons.send_rounded),
                    label: Text(_sending ? 'Transferring...' : 'Send at Max Speed'),
                  ),
                ),
              ],
            ),
          ),
        ),
        if (_lastSendResult != null) ...[
          const SizedBox(height: 16),
          Card(
            child: Padding(
              padding: const EdgeInsets.all(18),
              child: _lastSendResult!['ok'] == true
                  ? Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        const Text('Transfer Complete',
                            style: TextStyle(fontWeight: FontWeight.w700, fontSize: 16)),
                        const SizedBox(height: 8),
                        Text(
                          'Files sent: ${_lastSendResult!['files_sent']} | Skipped (BLAKE3 match): ${_lastSendResult!['files_skipped']}',
                        ),
                        Text(
                          'Speed: ${(_lastSendResult!['effective_mbps'] as num).toStringAsFixed(2)} MB/s | Time: ${(_lastSendResult!['duration_secs'] as num).toStringAsFixed(2)}s',
                        ),
                      ],
                    )
                  : Text(
                      'Transfer failed: ${_lastSendResult!['error']}',
                      style: TextStyle(color: Theme.of(context).colorScheme.error),
                    ),
            ),
          ),
        ],
      ],
    );
  }

  Widget _buildReceiveView(BuildContext context) {
    final lanText = _health.lanIps.isEmpty ? 'No LAN IP detected' : _health.lanIps.join(', ');
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                Text('Receive Node', style: Theme.of(context).textTheme.titleLarge),
                Chip(
                  label: Text(_receiverRunning ? 'Listening :53318' : 'Stopped'),
                  avatar: Icon(
                    _receiverRunning ? Icons.check_circle_rounded : Icons.pause_circle_rounded,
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
            SwitchListTile(
              title: const Text('Quick Save (auto-accept incoming)'),
              value: _quickSave,
              onChanged: (v) => setState(() => _quickSave = v),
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
            const SizedBox(height: 12),
            SizedBox(
              width: double.infinity,
              height: 48,
              child: FilledButton.icon(
                onPressed: _receiverRunning ? null : _startReceiver,
                icon: const Icon(Icons.play_arrow_rounded),
                label: Text(_receiverRunning ? 'Receiver Active' : 'Start Receiver'),
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildWebShareView(BuildContext context) {
    final hostIp = _health.lanIps.isNotEmpty ? _health.lanIps.first : '127.0.0.1';
    final url = 'http://$hostIp:8080';
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text('Two-Way Browser Share', style: Theme.of(context).textTheme.titleLarge),
            const SizedBox(height: 6),
            const Text('Let any phone or PC on your Wi-Fi download or drag-and-drop upload files without installing an app.'),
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
                    style: const TextStyle(fontFamily: 'monospace', fontSize: 16, fontWeight: FontWeight.w600),
                  ),
                ),
                IconButton(
                  tooltip: 'Copy URL',
                  onPressed: () {
                    Clipboard.setData(ClipboardData(text: url));
                    ScaffoldMessenger.of(context).showSnackBar(
                      const SnackBar(content: Text('Web Share URL copied')),
                    );
                  },
                  icon: const Icon(Icons.copy_rounded),
                ),
              ],
            ),
            const SizedBox(height: 16),
            SizedBox(
              width: double.infinity,
              height: 48,
              child: FilledButton.icon(
                onPressed: _webShareRunning ? null : _startWebShare,
                icon: const Icon(Icons.public_rounded),
                label: Text(_webShareRunning ? 'Web Share Running on :8080' : 'Start Web Share Server'),
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildNetworkAndSettingsView(BuildContext context) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text('Engine & Network Diagnostics', style: Theme.of(context).textTheme.titleLarge),
            const SizedBox(height: 12),
            ListTile(
              leading: const Icon(Icons.memory_rounded),
              title: const Text('Rust Core Engine'),
              subtitle: Text('$_engineVersion (FFI loaded: ${_bridge.isLoaded})'),
            ),
            ListTile(
              leading: Icon(_health.vpnDetected ? Icons.vpn_lock_rounded : Icons.verified_user_rounded),
              title: Text(_health.vpnDetected ? 'VPN Tunnel Active' : 'No VPN Interference Detected'),
              subtitle: Text(
                _health.vpnDetected
                    ? 'Detected interfaces: ${_health.vpnInterfaces.join(', ')}'
                    : 'Direct LAN routing is clear for maximum throughput.',
              ),
            ),
            ListTile(
              leading: const Icon(Icons.lan_rounded),
              title: const Text('Physical LAN Interfaces'),
              subtitle: Text(_health.lanIps.isEmpty ? 'None found' : _health.lanIps.join(', ')),
            ),
          ],
        ),
      ),
    );
  }
}
