import 'package:flutter/material.dart';

void main() {
  runApp(const BetterLocalSendApp());
}

class BetterLocalSendApp extends StatelessWidget {
  const BetterLocalSendApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'BetterLocalSend',
      debugShowCheckedModeBanner: false,
      theme: ThemeData(
        colorSchemeSeed: const Color(0xFF38BDF8),
        brightness: Brightness.dark,
        useMaterial3: true,
      ),
      home: const HomeShell(),
    );
  }
}

class HomeShell extends StatefulWidget {
  const HomeShell({super.key});

  @override
  State<HomeShell> createState() => _HomeShellState();
}

class _HomeShellState extends State<HomeShell> {
  int _index = 0;

  static const _pages = <_TabSpec>[
    _TabSpec('Receive', Icons.download_rounded, 'Listening on LAN • Multi-Stream + Resume'),
    _TabSpec('Send', Icons.upload_rounded, 'Parallel 8x Streams • Adaptive Zstd • Batching'),
    _TabSpec('Web Share', Icons.qr_code_2_rounded, 'Two-Way Browser Upload & Download'),
    _TabSpec('Clipboard', Icons.content_paste_go_rounded, 'Live Clipboard & Remote Shared Folder'),
    _TabSpec('Settings', Icons.tune_rounded, 'Streams, Compression, BLAKE3 & Network'),
  ];

  @override
  Widget build(BuildContext context) {
    final current = _pages[_index];
    return Scaffold(
      appBar: AppBar(title: Text('BetterLocalSend — ${current.title}')),
      body: Center(
        child: Padding(
          padding: const EdgeInsets.all(24),
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              Icon(current.icon, size: 64, color: Theme.of(context).colorScheme.primary),
              const SizedBox(height: 16),
              Text(current.title, style: Theme.of(context).textTheme.headlineSmall),
              const SizedBox(height: 8),
              Text(current.subtitle, textAlign: TextAlign.center),
            ],
          ),
        ),
      ),
      bottomNavigationBar: NavigationBar(
        selectedIndex: _index,
        onDestinationSelected: (i) => setState(() => _index = i),
        destinations: _pages
            .map((p) => NavigationDestination(icon: Icon(p.icon), label: p.title))
            .toList(),
      ),
    );
  }
}

class _TabSpec {
  const _TabSpec(this.title, this.icon, this.subtitle);
  final String title;
  final IconData icon;
  final String subtitle;
}
