import 'package:flutter/material.dart';
import 'package:desktop_multi_window/desktop_multi_window.dart';
import 'package:flutter_hbb/common.dart' hide Dialog;
import 'package:flutter_hbb/consts.dart';
import 'package:flutter_hbb/desktop/pages/desktop_home_page.dart';
import 'package:flutter_hbb/desktop/pages/desktop_setting_page.dart';
import 'package:flutter_hbb/models/platform_model.dart';
import 'package:flutter_hbb/models/server_model.dart';
import 'package:flutter_hbb/utils/pocketdesk_ui.dart';
import 'package:flutter_hbb/utils/wg_tunnel.dart';
import 'package:get/get.dart';
import 'package:provider/provider.dart';

/// Bespoke macOS Sequoia / Linear Two-Column Settings Studio for PocketDesk.
/// Completely replaces RustDesk's legacy 7-tab checkbox wall while wiring every
/// control to real live RustDesk FFI options.
Future<void> _broadcastMacResolutionPreference(String key, String value) async {
  // Session windows run in separate processes; update their in-memory config too.
  try {
    for (final id in await DesktopMultiWindow.getAllSubWindowIds()) {
      try {
        await DesktopMultiWindow.invokeMethod(id, 'pocketdesk-rematch-mac-resolution',
            {'key': key, 'value': value});
      } catch (e) { debugPrint('AUTO_RES_MATCH window $id unavailable: $e'); }
    }
  } catch (e) { debugPrint('AUTO_RES_MATCH broadcast failed: $e'); }
}

class PocketDeskSettingsStudio extends StatefulWidget {
  final SettingsTabKey initialTab;
  const PocketDeskSettingsStudio({
    Key? key,
    this.initialTab = SettingsTabKey.general,
  }) : super(key: key);

  @override
  State<PocketDeskSettingsStudio> createState() =>
      _PocketDeskSettingsStudioState();
}

class _PocketDeskSettingsStudioState extends State<PocketDeskSettingsStudio> {
  // 0: 通用与外观, 1: 画质与编码, 2: 网络与安全, 3: 关于 PocketDesk
  late int _subIndex;
  late double _targetFps;
  late double _maxBitrateMbps;
  late String _hidpiCaptureMode;
  late String _sharpenMode;
  late double _sharpenStrength;

  late bool _openInNewTab;
  late bool _keepAwake;
  late bool _confirmCloseTabs;
  late bool _hwCodec;
  late bool _enableAbr;
  late bool _useTextureRender;
  late bool _multiEdgeBall;
  late bool _directIp;
  late bool _udpPunch;
  late bool _tcpPunch;
  late bool _autoRetinaMatch;
  late bool _macosRemoteHiDPI;
  late bool _udpRelayEnabled;
  late bool _realtimeQuicEnabled;
  late bool _webrtcCcEnabled;
  late bool _kcpStrictCcEnabled;

  @override
  void initState() {
    super.initState();
    _subIndex = _mapSettingsTabKey(widget.initialTab);
    _loadAllOptions();
  }

  @override
  void didUpdateWidget(covariant PocketDeskSettingsStudio oldWidget) {
    super.didUpdateWidget(oldWidget);
    if (oldWidget.initialTab != widget.initialTab) {
      setState(() {
        _subIndex = _mapSettingsTabKey(widget.initialTab);
      });
    }
  }

  int _mapSettingsTabKey(SettingsTabKey key) {
    switch (key) {
      case SettingsTabKey.display:
        return 1;
      case SettingsTabKey.network:
      case SettingsTabKey.safety:
        return 2;
      case SettingsTabKey.about:
        return 3;
      default:
        return 0;
    }
  }

  void _loadAllOptions() {
    final fpsRaw = bind.mainGetUserDefaultOption(key: 'custom-fps').trim();
    _targetFps = (double.tryParse(fpsRaw) ?? 60).clamp(30, 120);

    final mbpsRaw =
        bind.mainGetOptionSync(key: 'macos-h265-max-mbps').trim();
    _maxBitrateMbps = (double.tryParse(mbpsRaw) ?? 24).clamp(6, 42);

    final hm = bind.mainGetOptionSync(key: 'macos-hidpi-capture-mode').trim();
    _hidpiCaptureMode = (hm == 'native' || hm == '2k' || hm == 'logical')
        ? hm
        : 'native';

    final sm = bind.mainGetOptionSync(key: 'macos-sharpen-mode').trim();
    _sharpenMode = (sm == 'off' || sm == 'hidpi' || sm == 'always')
        ? sm
        : 'hidpi';

    final ss = bind.mainGetOptionSync(key: 'macos-sharpen-strength').trim();
    _sharpenStrength = (double.tryParse(ss) ?? 35).clamp(0, 100);

    _openInNewTab = mainGetLocalBoolOptionSync(kOptionOpenNewConnInTabs);
    _keepAwake =
        mainGetLocalBoolOptionSync(kOptionKeepAwakeDuringOutgoingSessions);
    _confirmCloseTabs =
        mainGetLocalBoolOptionSync(kOptionEnableConfirmClosingTabs);
    _hwCodec = mainGetBoolOptionSync(kOptionEnableHwcodec);
    _enableAbr = mainGetBoolOptionSync(kOptionEnableAbr);
    _useTextureRender = bind.mainGetUseTextureRender();
    _multiEdgeBall =
        bind.mainGetLocalOption(key: kOptionAllowMultiEdgeToolbarDock) != 'N';
    _directIp = option2bool(
        kOptionDirectServer, bind.mainGetOptionSync(key: kOptionDirectServer));
    _udpPunch = mainGetLocalBoolOptionSync(kOptionEnableUdpPunch);
    _tcpPunch = mainGetLocalBoolOptionSync(kOptionEnableTcpPunch);
    _autoRetinaMatch =
        bind.mainGetLocalOption(key: 'disable-auto-retina-match') != 'Y';
    _macosRemoteHiDPI =
        bind.mainGetOptionSync(key: 'macos-remote-hidpi').trim() == 'Y';
    _realtimeQuicEnabled = bind.mainGetOptionSync(key: 'enable-realtime-quic').trim() == 'Y';
    _udpRelayEnabled =
        bind.mainGetOptionSync(key: 'enable-udp-relay').trim() == 'Y' &&
            bind.mainGetOptionSync(key: 'disable-udp-relay').trim() != 'Y';
    final wcc = bind
        .mainGetOptionSync(key: 'allow-webrtc-congestion-control')
        .trim()
        .toUpperCase();
    _webrtcCcEnabled = wcc != 'N' && wcc != 'FALSE' && wcc != '0';
    final kcc = bind
        .mainGetOptionSync(key: 'allow-kcp-congestion-control')
        .trim()
        .toUpperCase();
    _kcpStrictCcEnabled = kcc == 'Y' || kcc == 'TRUE' || kcc == '1';
  }

  void _openLegacyAdvancedDialog(BuildContext context) {
    showDialog(
      context: context,
      builder: (ctx) => Dialog(
        backgroundColor: PocketDeskTheme.bg(ctx),
        shape: RoundedRectangleBorder(
          borderRadius: BorderRadius.circular(16),
          side: BorderSide(color: PocketDeskTheme.borderColor(ctx)),
        ),
        child: SizedBox(
          width: 860,
          height: 600,
          child: Column(
            children: [
              Container(
                height: 44,
                padding: const EdgeInsets.symmetric(horizontal: 16),
                decoration: BoxDecoration(
                  color: PocketDeskTheme.railBg(ctx),
                  borderRadius:
                      const BorderRadius.vertical(top: Radius.circular(16)),
                  border: Border(
                    bottom:
                        BorderSide(color: PocketDeskTheme.borderColor(ctx)),
                  ),
                ),
                child: Row(
                  children: [
                    Text(
                      '高级底层设置',
                      style: TextStyle(
                        fontSize: 13.5,
                        fontWeight: FontWeight.w600,
                        color: PocketDeskTheme.textPrimary(ctx),
                      ),
                    ),
                    const Spacer(),
                    IconButton(
                      icon: const Icon(Icons.close_rounded, size: 18),
                      onPressed: () => Navigator.of(ctx).pop(),
                    ),
                  ],
                ),
              ),
              Expanded(
                child: ClipRRect(
                  borderRadius:
                      const BorderRadius.vertical(bottom: Radius.circular(16)),
                  child: DesktopSettingPage(
                    key: const ValueKey('pocketdesk_legacy_advanced_dialog'),
                    initialTabkey: SettingsTabKey.general,
                  ),
                ),
              ),
            ],
          ),
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    final nav = PocketDeskNavController.maybeFind();
    return Obx(() {
      if (nav != null) {
        final req = nav.requestedSettingTab.value;
        // Touch observable so external openSettings(tab) jumps sub-tab reactively
        final _ = req;
      }
      return Row(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          // Left Sub-Navigation Column (196px)
          Container(
            width: 196,
            padding: const EdgeInsets.all(14),
            decoration: BoxDecoration(
              color: PocketDeskTheme.subtleBg(context),
              border: Border(
                right: BorderSide(
                  color: PocketDeskTheme.borderColor(context),
                  width: 1,
                ),
              ),
            ),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Padding(
                  padding: const EdgeInsets.fromLTRB(10, 4, 10, 10),
                  child: Text(
                    '偏好设置',
                    style: TextStyle(
                      fontSize: 12,
                      fontWeight: FontWeight.w600,
                      letterSpacing: 0.3,
                      color: PocketDeskTheme.subtleText(context),
                    ),
                  ),
                ),
                _navItem(
                  context,
                  index: 0,
                  icon: Icons.dashboard_customize_outlined,
                  label: '通用与外观',
                ),
                const SizedBox(height: 4),
                _navItem(
                  context,
                  index: 1,
                  icon: Icons.bolt_rounded,
                  label: '画质与编码',
                ),
                const SizedBox(height: 4),
                _navItem(
                  context,
                  index: 2,
                  icon: Icons.shield_outlined,
                  label: '网络与安全',
                ),
                const SizedBox(height: 4),
                _navItem(
                  context,
                  index: 3,
                  icon: Icons.info_outline_rounded,
                  label: '关于 PocketDesk',
                ),
                const Spacer(),
                Container(
                  padding: const EdgeInsets.fromLTRB(10, 12, 10, 2),
                  decoration: BoxDecoration(
                    border: Border(
                      top: BorderSide(
                        color: PocketDeskTheme.borderColor(context),
                      ),
                    ),
                  ),
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(
                        '核心引擎 · RustDesk',
                        style: TextStyle(
                          fontSize: 11.5,
                          fontWeight: FontWeight.w500,
                          color: PocketDeskTheme.subtleText(context),
                        ),
                      ),
                      const SizedBox(height: 5),
                      Row(
                        children: [
                          Container(
                            width: 6,
                            height: 6,
                            decoration: const BoxDecoration(
                              color: Color(0xFF34D399),
                              shape: BoxShape.circle,
                            ),
                          ),
                          const SizedBox(width: 6),
                          Text(
                            '本地配置已同步',
                            style: TextStyle(
                              fontSize: 11,
                              color: PocketDeskTheme.successText(context),
                            ),
                          ),
                        ],
                      ),
                    ],
                  ),
                ),
              ],
            ),
          ),

          // Right Settings Content Area
          Expanded(
            child: SingleChildScrollView(
              padding: const EdgeInsets.all(24),
              child: Align(
                alignment: Alignment.topLeft,
                child: ConstrainedBox(
                  constraints: const BoxConstraints(maxWidth: 680),
                  child: _buildSubPane(context),
                ),
              ),
            ),
          ),
        ],
      );
    });
  }

  Widget _navItem(
    BuildContext context, {
    required int index,
    required IconData icon,
    required String label,
  }) {
    final active = _subIndex == index;
    return InkWell(
      onTap: () => setState(() => _subIndex = index),
      borderRadius: BorderRadius.circular(11),
      child: Container(
        height: 36,
        padding: const EdgeInsets.symmetric(horizontal: 10),
        decoration: BoxDecoration(
          color: active
              ? PocketDeskTheme.accentSoft(context)
              : Colors.transparent,
          borderRadius: BorderRadius.circular(11),
        ),
        child: Row(
          children: [
            Icon(
              icon,
              size: 16,
              color: active
                  ? PocketDeskTheme.accentText(context)
                  : PocketDeskTheme.subtleText(context),
            ),
            const SizedBox(width: 10),
            Expanded(
              child: Text(
                label,
                maxLines: 1,
                overflow: TextOverflow.ellipsis,
                style: TextStyle(
                  fontSize: 12.5,
                  fontWeight: active ? FontWeight.w600 : FontWeight.w500,
                  color: active
                      ? PocketDeskTheme.accentText(context)
                      : PocketDeskTheme.textPrimary(context),
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildSubPane(BuildContext context) {
    switch (_subIndex) {
      case 0:
        return _buildGeneralPane(context);
      case 1:
        return _buildCodecPane(context);
      case 2:
        return _buildNetworkSecurityPane(context);
      default:
        return _buildAboutPane(context);
    }
  }

  Widget _paneHeader(BuildContext context, String title, String subtitle) {
    return Padding(
      padding: const EdgeInsets.only(bottom: 16),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Text(
            title,
            style: TextStyle(
              fontSize: 16,
              fontWeight: FontWeight.w700,
              letterSpacing: -0.2,
              color: PocketDeskTheme.textPrimary(context),
            ),
          ),
          const SizedBox(height: 4),
          Text(
            subtitle,
            style: TextStyle(
              fontSize: 12,
              color: PocketDeskTheme.subtleText(context),
            ),
          ),
        ],
      ),
    );
  }

  Widget _toggleRow(
    BuildContext context, {
    required String title,
    required String subtitle,
    required bool value,
    required ValueChanged<bool> onChanged,
  }) {
    return Padding(
      padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 13),
      child: Row(
        children: [
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  title,
                  style: TextStyle(
                    fontSize: 13,
                    fontWeight: FontWeight.w500,
                    color: PocketDeskTheme.textPrimary(context),
                  ),
                ),
                const SizedBox(height: 3),
                Text(
                  subtitle,
                  style: TextStyle(
                    fontSize: 11.5,
                    color: PocketDeskTheme.subtleText(context),
                  ),
                ),
              ],
            ),
          ),
          const SizedBox(width: 14),
          Switch(
            value: value,
            onChanged: onChanged,
          ),
        ],
      ),
    );
  }

  Widget _divider(BuildContext context) =>
      Divider(height: 1, color: PocketDeskTheme.dividerColor(context));

  // ---------------------------------------------------------------------------
  // Sub-tab 0: 通用与外观
  // ---------------------------------------------------------------------------
  Widget _buildGeneralPane(BuildContext context) {
    final currentTheme = MyTheme.getThemeModePreference().toShortString();
    final isThemeFixed = isOptionFixed(kCommConfKeyTheme);
    final wgSvc = WgTunnelService.instance;

    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        _paneHeader(
          context,
          '通用与外观',
          '定制 PocketDesk 主题外观、托盘常驻与窗口行为',
        ),

        // Visual 3-Card Theme Selector
        PocketDeskGlassCard(
          radius: 16,
          padding: const EdgeInsets.only(top: 14, bottom: 4),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Padding(
                padding: const EdgeInsets.fromLTRB(16, 0, 16, 8),
                child: Text(
                  '外观主题',
                  style: TextStyle(
                    fontSize: 13,
                    fontWeight: FontWeight.w600,
                    color: PocketDeskTheme.textPrimary(context),
                  ),
                ),
              ),
              PocketDeskThemeSelector(
                current: currentTheme,
                disabled: isThemeFixed,
                onChanged: (v) async {
                  await MyTheme.changeDarkMode(MyTheme.themeModeFromString(v));
                  if (mounted) setState(() {});
                },
              ),
            ],
          ),
        ),
        const SizedBox(height: 16),

        // Grouped Apple-style Toggle Rows
        PocketDeskGlassCard(
          radius: 16,
          child: Column(
            children: [
              if (wgSvc.isSupported) ...[
                Obx(() => _toggleRow(
                      context,
                      title: '关闭主窗口时最小化到系统托盘',
                      subtitle: isMacOS
                          ? '点红叉隐藏窗口与程序坞，仅常驻顶部菜单栏托盘（点黄 - 为缩小到程序坞）'
                          : '隐藏窗口但不退出进程，保持内置 WireGuard 隧道不断线',
                      value: wgSvc.closeToTray.value,
                      onChanged: (v) => wgSvc.setCloseToTray(v),
                    )),
                _divider(context),
                Obx(() => _toggleRow(
                      context,
                      title: '在主控台显示 WireGuard 实时状态栏',
                      subtitle: '关闭后主界面更简洁，仍可通过左侧「隧道中心」或托盘菜单随时控制',
                      value: wgSvc.showStatusBar.value,
                      onChanged: (v) => wgSvc.setShowStatusBar(v),
                    )),
                _divider(context),
              ],
              _toggleRow(
                context,
                title: '在新标签页中打开远程连接',
                subtitle: '同时控制多台设备时自动合并在同一个远程窗口标签栏中',
                value: _openInNewTab,
                onChanged: (v) async {
                  await mainSetLocalBoolOption(kOptionOpenNewConnInTabs, v);
                  setState(() => _openInNewTab = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '远控会话期间保持电脑唤醒',
                subtitle: '防止长时间远程办公时本机屏幕自动休眠断开',
                value: _keepAwake,
                onChanged: (v) async {
                  await mainSetLocalBoolOption(
                      kOptionKeepAwakeDuringOutgoingSessions, v);
                  setState(() => _keepAwake = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '关闭多个远程标签页前提示确认',
                subtitle: '避免误点关闭按钮导致多个进行中的会话同时中断',
                value: _confirmCloseTabs,
                onChanged: (v) async {
                  await mainSetLocalBoolOption(
                      kOptionEnableConfirmClosingTabs, v);
                  setState(() => _confirmCloseTabs = v);
                },
              ),
            ],
          ),
        ),
        const SizedBox(height: 16),

        // Quick Window / Tray / Advanced Actions
        PocketDeskGlassCard(
          radius: 16,
          padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 12),
          child: Wrap(
            spacing: 10,
            runSpacing: 8,
            crossAxisAlignment: WrapCrossAlignment.center,
            children: [
              if (wgSvc.isSupported)
                OutlinedButton.icon(
                  onPressed: () => wgSvc.minimizeMainWindowToTray(),
                  style: OutlinedButton.styleFrom(
                    minimumSize: const Size(0, 32),
                    padding: const EdgeInsets.symmetric(horizontal: 12),
                    shape: RoundedRectangleBorder(
                        borderRadius: BorderRadius.circular(10)),
                    side: BorderSide(
                        color: PocketDeskTheme.borderColor(context)),
                  ),
                  icon: const Icon(Icons.south_east_rounded, size: 15),
                  label: const Text('立即收进托盘',
                      style: TextStyle(fontSize: 12)),
                ),
              OutlinedButton.icon(
                onPressed: () => _openLegacyAdvancedDialog(context),
                style: OutlinedButton.styleFrom(
                  minimumSize: const Size(0, 32),
                  padding: const EdgeInsets.symmetric(horizontal: 12),
                  shape: RoundedRectangleBorder(
                      borderRadius: BorderRadius.circular(10)),
                  side:
                      BorderSide(color: PocketDeskTheme.borderColor(context)),
                ),
                icon: const Icon(Icons.tune_rounded, size: 15),
                label:
                    const Text('更多高级选项...', style: TextStyle(fontSize: 12)),
              ),
              if (wgSvc.isSupported)
                TextButton.icon(
                  onPressed: () => wgSvc.quitApplication(),
                  icon: const Icon(Icons.power_settings_new_rounded,
                      size: 15, color: Colors.redAccent),
                  label: const Text(
                    '彻底退出 PocketDesk',
                    style: TextStyle(fontSize: 12, color: Colors.redAccent),
                  ),
                ),
            ],
          ),
        ),
      ],
    );
  }

  // ---------------------------------------------------------------------------
  // Sub-tab 1: 画质与编码
  // ---------------------------------------------------------------------------
  Widget _buildCodecPane(BuildContext context) {
    const fpsChoices = <int>[30, 60, 90, 120];
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        _paneHeader(
          context,
          '画质与编码引擎',
          '直连硬件编解码与帧率策略，平衡极低延迟与 4K 锐利画质',
        ),

        // FPS Segmented Control + Hardware Bitrate Slider Card
        PocketDeskGlassCard(
          radius: 16,
          padding: const EdgeInsets.all(16),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Row(
                children: [
                  Expanded(
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        Text(
                          '目标帧率上限（自动同步采集帧率）',
                          style: TextStyle(
                            fontSize: 13,
                            fontWeight: FontWeight.w500,
                            color: PocketDeskTheme.textPrimary(context),
                          ),
                        ),
                        const SizedBox(height: 3),
                        Text(
                          '局域网或高刷屏可开启 90/120fps，弱网由 ABR 自动平滑降帧',
                          style: TextStyle(
                            fontSize: 11.5,
                            color: PocketDeskTheme.subtleText(context),
                          ),
                        ),
                      ],
                    ),
                  ),
                  const SizedBox(width: 12),
                  Container(
                    padding: const EdgeInsets.all(3),
                    decoration: BoxDecoration(
                      color: PocketDeskTheme.bg(context),
                      borderRadius: BorderRadius.circular(11),
                      border: Border.all(
                          color: PocketDeskTheme.borderColor(context)),
                    ),
                    child: Row(
                      mainAxisSize: MainAxisSize.min,
                      children: fpsChoices.map((fps) {
                        final active = _targetFps.round() == fps;
                        return InkWell(
                          onTap: () async {
                            await bind.mainSetUserDefaultOption(
                              key: 'custom-fps',
                              value: fps.toString(),
                            );
                            setState(() => _targetFps = fps.toDouble());
                          },
                          borderRadius: BorderRadius.circular(8),
                          child: Container(
                            height: 28,
                            padding: const EdgeInsets.symmetric(horizontal: 11),
                            alignment: Alignment.center,
                            decoration: BoxDecoration(
                              color: active
                                  ? PocketDeskTheme.primary
                                  : Colors.transparent,
                              borderRadius: BorderRadius.circular(8),
                            ),
                            child: Text(
                              '$fps',
                              style: PocketDeskTheme.monoStyle(
                                context,
                                fontSize: 12,
                                fontWeight: active
                                    ? FontWeight.w700
                                    : FontWeight.w500,
                                color: active
                                    ? Colors.white
                                    : PocketDeskTheme.subtleText(context),
                              ),
                            ),
                          ),
                        );
                      }).toList(),
                    ),
                  ),
                ],
              ),
              if (isMacOS) ...[
                const SizedBox(height: 14),
                _divider(context),
                const SizedBox(height: 14),
                Row(
                  mainAxisAlignment: MainAxisAlignment.spaceBetween,
                  children: [
                    Text(
                      '硬件 H.265 最大码率上限 (VideoToolbox)',
                      style: TextStyle(
                        fontSize: 13,
                        fontWeight: FontWeight.w500,
                        color: PocketDeskTheme.textPrimary(context),
                      ),
                    ),
                    Text(
                      '${_maxBitrateMbps.round()} Mbps',
                      style: PocketDeskTheme.monoStyle(
                        context,
                        fontSize: 12.5,
                        fontWeight: FontWeight.w700,
                        color: PocketDeskTheme.accentText(context),
                      ),
                    ),
                  ],
                ),
                Slider(
                  min: 6,
                  max: 42,
                  divisions: 36,
                  value: _maxBitrateMbps.clamp(6, 42),
                  activeColor: PocketDeskTheme.primary,
                  onChanged: (v) => setState(() => _maxBitrateMbps = v),
                  onChangeEnd: (v) async {
                    await bind.mainSetOption(
                      key: 'macos-h265-max-mbps',
                      value: v.round().toString(),
                    );
                  },
                ),
                Row(
                  mainAxisAlignment: MainAxisAlignment.spaceBetween,
                  children: [
                    Text('6M 省流',
                        style: PocketDeskTheme.monoStyle(context,
                            fontSize: 11,
                            color: PocketDeskTheme.subtleText(context))),
                    Text('24M 高清推荐',
                        style: PocketDeskTheme.monoStyle(context,
                            fontSize: 11,
                            color: PocketDeskTheme.subtleText(context))),
                    Text('42M 局域网极限',
                        style: PocketDeskTheme.monoStyle(context,
                            fontSize: 11,
                            color: PocketDeskTheme.subtleText(context))),
                  ],
                ),
                const SizedBox(height: 14),
                _divider(context),
                const SizedBox(height: 14),
                Row(
                  children: [
                    Expanded(
                      child: Column(
                        crossAxisAlignment: CrossAxisAlignment.start,
                        children: [
                          Text(
                            'macOS HiDPI 采集分辨率',
                            style: TextStyle(
                              fontSize: 13,
                              fontWeight: FontWeight.w500,
                              color: PocketDeskTheme.textPrimary(context),
                            ),
                          ),
                          const SizedBox(height: 2),
                          Text(
                            '默认直采原生 Retina 物理像素（最高 4K），避免 2:1 降采样导致文字发糊',
                            style: TextStyle(
                              fontSize: 11.5,
                              color: PocketDeskTheme.subtleText(context),
                            ),
                          ),
                        ],
                      ),
                    ),
                    Container(
                      padding: const EdgeInsets.all(3),
                      decoration: BoxDecoration(
                        color: PocketDeskTheme.bg(context),
                        borderRadius: BorderRadius.circular(10),
                        border: Border.all(
                            color: PocketDeskTheme.borderColor(context)),
                      ),
                      child: Row(
                        mainAxisSize: MainAxisSize.min,
                        children: [
                          _hidpiModeChip(context, 'native', '原生 Retina'),
                          _hidpiModeChip(context, '2k', '2K'),
                          _hidpiModeChip(context, 'logical', '1080p'),
                        ],
                      ),
                    ),
                  ],
                ),
                const SizedBox(height: 14),
                _divider(context),
                const SizedBox(height: 14),
                Row(
                  children: [
                    Expanded(
                      child: Column(
                        crossAxisAlignment: CrossAxisAlignment.start,
                        children: [
                          Text(
                            'macOS HiDPI 画面锐化策略',
                            style: TextStyle(
                              fontSize: 13,
                              fontWeight: FontWeight.w500,
                              color: PocketDeskTheme.textPrimary(context),
                            ),
                          ),
                          const SizedBox(height: 2),
                          Text(
                            '优化 1080p/2K 缩放下的文字边缘清晰度（强度 ${_sharpenStrength.round()}%）',
                            style: TextStyle(
                              fontSize: 11.5,
                              color: PocketDeskTheme.subtleText(context),
                            ),
                          ),
                        ],
                      ),
                    ),
                    Container(
                      padding: const EdgeInsets.all(3),
                      decoration: BoxDecoration(
                        color: PocketDeskTheme.bg(context),
                        borderRadius: BorderRadius.circular(10),
                        border: Border.all(
                            color: PocketDeskTheme.borderColor(context)),
                      ),
                      child: Row(
                        mainAxisSize: MainAxisSize.min,
                        children: [
                          _segChip(context, 'off', '关闭'),
                          _segChip(context, 'hidpi', 'HiDPI'),
                          _segChip(context, 'always', '始终'),
                        ],
                      ),
                    ),
                  ],
                ),
              ],
            ],
          ),
        ),
        const SizedBox(height: 16),

        // Grouped Codec & Rendering Toggles
        PocketDeskGlassCard(
          radius: 16,
          child: Column(
            children: [
              _toggleRow(
                context,
                title: isMacOS
                    ? '远控连接时开启 macOS HiDPI'
                    : '远控 macOS 时开启 HiDPI（仅远控 Mac 生效）',
                subtitle: isMacOS
                    ? '默认关闭（远控连入自动切 1× 非 HiDPI 稳跑 60fps，断开后自动恢复原显示设置）；开启后连入启用 HiDPI，断开同样恢复原设置'
                    : '提示：仅在远控 macOS 设备时生效，远控非 macOS 设备时该开关不生效。默认关闭（连入自动关闭 Mac 的 HiDPI 稳跑 60fps，断开自动恢复 Mac 原设置）',
                value: _macosRemoteHiDPI,
                onChanged: (v) async {
                  await bind.mainSetOption(
                      key: 'macos-remote-hidpi', value: v ? 'Y' : 'N');
                  setState(() => _macosRemoteHiDPI = v);
                  await _broadcastMacResolutionPreference('macos-remote-hidpi', v ? 'Y' : 'N');
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '优先硬件 H.265（Apple VideoToolbox / NVENC）',
                subtitle: '启用硬件加速低延迟码控，大幅降低 CPU 占用并防止退化至软编',
                value: _hwCodec,
                onChanged: (v) async {
                  await bind.mainSetOption(
                      key: kOptionEnableHwcodec, value: v ? 'Y' : 'N');
                  if (v) {
                    bind.mainCheckHwcodec();
                  }
                  setState(() => _hwCodec = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '启用自适应码率与帧率 (ABR)',
                subtitle: '公网波动或丢包时快速平滑降码率保跟手，网络恢复后自动回升',
                value: _enableAbr,
                onChanged: (v) async {
                  await bind.mainSetOption(
                      key: kOptionEnableAbr, value: v ? 'Y' : 'N');
                  setState(() => _enableAbr = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '启用 GPU 纹理硬件渲染',
                subtitle: '使用原生 GPU 纹理管线渲染远控画面，高刷更顺滑',
                value: _useTextureRender,
                onChanged: (v) async {
                  await bind.mainSetLocalOption(
                      key: kOptionTextureRender, value: v ? 'Y' : 'N');
                  setState(() => _useTextureRender = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '允许远控悬浮球自由停靠任意边缘',
                subtitle: '可拖拽磨砂悬浮球至屏幕左/右/上/下任意边，避免遮挡画面',
                value: _multiEdgeBall,
                onChanged: (v) async {
                  await mainSetLocalBoolOption(
                      kOptionAllowMultiEdgeToolbarDock, v);
                  setState(() => _multiEdgeBall = v);
                },
              ),
            ],
          ),
        ),
      ],
    );
  }

  Widget _hidpiModeChip(BuildContext context, String value, String label) {
    final active = _hidpiCaptureMode == value;
    return InkWell(
      onTap: () async {
        await bind.mainSetOption(key: 'macos-hidpi-capture-mode', value: value);
        setState(() => _hidpiCaptureMode = value);
      },
      borderRadius: BorderRadius.circular(8),
      child: Container(
        height: 26,
        padding: const EdgeInsets.symmetric(horizontal: 10),
        alignment: Alignment.center,
        decoration: BoxDecoration(
          color: active ? PocketDeskTheme.primary : Colors.transparent,
          borderRadius: BorderRadius.circular(8),
        ),
        child: Text(
          label,
          style: TextStyle(
            fontSize: 11.5,
            fontWeight: active ? FontWeight.w600 : FontWeight.w500,
            color:
                active ? Colors.white : PocketDeskTheme.subtleText(context),
          ),
        ),
      ),
    );
  }

  Widget _segChip(BuildContext context, String value, String label) {
    final active = _sharpenMode == value;
    return InkWell(
      onTap: () async {
        await bind.mainSetOption(key: 'macos-sharpen-mode', value: value);
        setState(() => _sharpenMode = value);
      },
      borderRadius: BorderRadius.circular(8),
      child: Container(
        height: 26,
        padding: const EdgeInsets.symmetric(horizontal: 10),
        alignment: Alignment.center,
        decoration: BoxDecoration(
          color: active ? PocketDeskTheme.primary : Colors.transparent,
          borderRadius: BorderRadius.circular(8),
        ),
        child: Text(
          label,
          style: TextStyle(
            fontSize: 11.5,
            fontWeight: active ? FontWeight.w600 : FontWeight.w500,
            color:
                active ? Colors.white : PocketDeskTheme.subtleText(context),
          ),
        ),
      ),
    );
  }

  // ---------------------------------------------------------------------------
  // Sub-tab 2: 网络与安全
  // ---------------------------------------------------------------------------
  Widget _buildNetworkSecurityPane(BuildContext context) {
    final wgSvc = WgTunnelService.instance;
    final nav = PocketDeskNavController.maybeFind();
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        _paneHeader(
          context,
          '网络与安全',
          '统一连接模式（9 位设备码与内网 IP 合并配置）、自建服务器与访问权限',
        ),

        // Unified 3-Mode Connection Card (no outer margin wrapper!)
        const PocketDeskNetworkModeCard(embeddedFullWidth: true),
        const SizedBox(height: 16),

        // Built-in WireGuard Quick Entry Card
        if (wgSvc.isSupported) ...[
          PocketDeskGlassCard(
            radius: 16,
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 13),
            child: Row(
              children: [
                Container(
                  width: 34,
                  height: 34,
                  decoration: BoxDecoration(
                    color: PocketDeskTheme.accentSoft(context),
                    borderRadius: BorderRadius.circular(10),
                  ),
                  child: Icon(Icons.shield_rounded,
                      size: 18, color: PocketDeskTheme.accentText(context)),
                ),
                const SizedBox(width: 12),
                Expanded(
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(
                        '内置 WireGuard 隧道',
                        style: TextStyle(
                          fontSize: 13,
                          fontWeight: FontWeight.w600,
                          color: PocketDeskTheme.textPrimary(context),
                        ),
                      ),
                      const SizedBox(height: 2),
                      Obx(() => Text(
                            wgSvc.statusLabel(),
                            style: TextStyle(
                              fontSize: 11.5,
                              color: wgSvc.running.value
                                  ? PocketDeskTheme.successText(context)
                                  : PocketDeskTheme.subtleText(context),
                            ),
                          )),
                    ],
                  ),
                ),
                OutlinedButton(
                  onPressed: () {
                    if (nav != null) {
                      nav.openTunnel();
                    } else {
                      showWgTunnelSettingsDialog();
                    }
                  },
                  style: OutlinedButton.styleFrom(
                    minimumSize: const Size(0, 32),
                    padding: const EdgeInsets.symmetric(horizontal: 12),
                    shape: RoundedRectangleBorder(
                        borderRadius: BorderRadius.circular(10)),
                    side: BorderSide(
                        color: PocketDeskTheme.borderColor(context)),
                  ),
                  child: const Text('前往隧道中心',
                      style: TextStyle(fontSize: 12)),
                ),
              ],
            ),
          ),
          const SizedBox(height: 16),
        ],

        // Security & Direct Access Toggles + Permanent Password
        PocketDeskGlassCard(
          radius: 16,
          child: Column(
            children: [
              _toggleRow(
                context,
                title: '启用 IP 直接访问 (21118)',
                subtitle: '配合内置 WireGuard 隧道可直接通过内网 IP 连接，无需经过中继',
                value: _directIp,
                onChanged: (v) async {
                  await bind.mainSetOption(
                      key: kOptionDirectServer, value: v ? 'Y' : 'N');
                  setState(() => _directIp = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '允许 UDP 打洞与 WebRTC 直连',
                subtitle: '通过自建服务器 9 位设备码连接时优先建立抗丢包 P2P 直连',
                value: _udpPunch,
                onChanged: (v) async {
                  await mainSetLocalBoolOption(kOptionEnableUdpPunch, v);
                  setState(() => _udpPunch = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '允许 TCP 打洞',
                subtitle: '在严格防火墙环境下辅助建立点对点连接',
                value: _tcpPunch,
                onChanged: (v) async {
                  await mainSetLocalBoolOption(kOptionEnableTcpPunch, v);
                  setState(() => _tcpPunch = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: 'UDP 中继传输',
                subtitle: '打开后默认走 UDP 中继，关闭后默认走 TCP 中继（当前公网推荐关闭）',
                value: _udpRelayEnabled,
                onChanged: (v) async {
                  await bind.mainSetOption(
                      key: 'enable-udp-relay', value: v ? 'Y' : 'N');
                  await bind.mainSetOption(
                      key: 'disable-udp-relay', value: v ? 'N' : 'Y');
                  setState(() => _udpRelayEnabled = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: 'QUIC 实时中继（灰度测试）',
                subtitle: '默认关闭；双方需支持并启用 UDP 中继。修改后请重新连接，用于对照测试',
                value: _realtimeQuicEnabled,
                onChanged: (v) async {
                  await bind.mainSetOption(key: 'enable-realtime-quic', value: v ? 'Y' : 'N');
                  setState(() => _realtimeQuicEnabled = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: 'WebRTC (SCTP) 拥塞控制（WG / 直连防抖动）',
                subtitle: '默认开启，消除跨公网 WireGuard / WebRTC 直连突发大帧引发的延迟飙升',
                value: _webrtcCcEnabled,
                onChanged: (v) async {
                  await bind.mainSetOption(
                      key: 'allow-webrtc-congestion-control',
                      value: v ? 'Y' : 'N');
                  setState(() => _webrtcCcEnabled = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '中继 KCP 严格拥塞窗口（nc=0）',
                subtitle: '默认关闭（使用 BBR-Lite 平滑限窗），仅用于 UDP 中继链路调优对比',
                value: _kcpStrictCcEnabled,
                onChanged: (v) async {
                  await bind.mainSetOption(
                      key: 'allow-kcp-congestion-control',
                      value: v ? 'Y' : 'N');
                  setState(() => _kcpStrictCcEnabled = v);
                },
              ),
              _divider(context),
              _toggleRow(
                context,
                title: '连接 macOS 时自动匹配分辨率（关闭 HiDPI，断开自动恢复）',
                subtitle: '远控 macOS 时自动切至与本机 1:1 对应的非 HiDPI 原生分辨率，断开后自动还原原 HiDPI',
                value: _autoRetinaMatch,
                onChanged: (v) async {
                  await bind.mainSetLocalOption(
                      key: 'disable-auto-retina-match', value: v ? 'N' : 'Y');
                  setState(() => _autoRetinaMatch = v);
                  await _broadcastMacResolutionPreference('disable-auto-retina-match', v ? 'N' : 'Y');
                },
              ),
              _divider(context),
              ChangeNotifierProvider<ServerModel>.value(
                value: gFFI.serverModel,
                child: Consumer<ServerModel>(
                  builder: (ctx, srv, _) {
                    final vm = srv.verificationMethod;
                    return Padding(
                      padding: const EdgeInsets.symmetric(
                          horizontal: 16, vertical: 13),
                      child: Row(
                        children: [
                          Expanded(
                            child: Column(
                              crossAxisAlignment: CrossAxisAlignment.start,
                              children: [
                                Text(
                                  '无人值守固定访问密码',
                                  style: TextStyle(
                                    fontSize: 13,
                                    fontWeight: FontWeight.w500,
                                    color: PocketDeskTheme.textPrimary(ctx),
                                  ),
                                ),
                                const SizedBox(height: 3),
                                Text(
                                  vm == kUsePermanentPassword
                                      ? '当前策略：仅使用固定密码（外出无需人工点同意）'
                                      : (vm == kUseBothPasswords
                                          ? '当前策略：同时支持固定密码与一次性密码'
                                          : '当前策略：仅使用一次性密码'),
                                  style: TextStyle(
                                    fontSize: 11.5,
                                    color: PocketDeskTheme.subtleText(ctx),
                                  ),
                                ),
                              ],
                            ),
                          ),
                          const SizedBox(width: 10),
                          OutlinedButton(
                            onPressed: () {
                              setPasswordDialog(notEmptyCallback: () async {
                                if (srv.verificationMethod ==
                                    kUseTemporaryPassword) {
                                  await bind.mainSetOption(
                                    key: kOptionVerificationMethod,
                                    value: kUseBothPasswords,
                                  );
                                }
                              });
                            },
                            style: OutlinedButton.styleFrom(
                              minimumSize: const Size(0, 32),
                              padding:
                                  const EdgeInsets.symmetric(horizontal: 12),
                              shape: RoundedRectangleBorder(
                                  borderRadius: BorderRadius.circular(10)),
                              side: BorderSide(
                                  color: PocketDeskTheme.borderColor(ctx)),
                            ),
                            child: const Text('设置固定密码',
                                style: TextStyle(fontSize: 12)),
                          ),
                        ],
                      ),
                    );
                  },
                ),
              ),
            ],
          ),
        ),
      ],
    );
  }

  // ---------------------------------------------------------------------------
  // Sub-tab 3: 关于 PocketDesk (No version number after RustDesk!)
  // ---------------------------------------------------------------------------
  Widget _buildAboutPane(BuildContext context) {
    return FutureBuilder<Map<String, String>>(
      future: () async {
        final buildDate = await bind.mainGetBuildDate();
        final fingerprint = await bind.mainGetFingerprint();
        final myId = await bind.mainGetMyId();
        return <String, String>{
          'buildDate': buildDate,
          'fingerprint': fingerprint,
          'myId': myId,
        };
      }(),
      builder: (ctx, snap) {
        final data = snap.data ?? const <String, String>{};
        return Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            _paneHeader(
              ctx,
              '关于 PocketDesk',
              'PocketDesk v4.7 · 前后台 UDP 基座无缝交接、RTT 中位数同步打洞、20s 断线快速重连与 macOS 自适应 HiDPI 引擎',
            ),
            PocketDeskAboutCard(
              version: '',
              buildDate: data['buildDate'] ?? '--',
              fingerprint: isWeb ? '' : (data['fingerprint'] ?? ''),
              myId: data['myId'] ?? '--',
              margin: EdgeInsets.zero,
            ),
          ],
        );
      },
    );
  }
}
