import 'dart:math' as math;
import 'dart:ui';

bool validPhysicalDisplay(Size size) => size.width.isFinite && size.height.isFinite &&
    math.max(size.width, size.height) >= 640 && math.min(size.width, size.height) >= 480;

Size? fitPhysicalDisplay(Size raw) {
  if (!validPhysicalDisplay(raw)) return null;
  final scale = math.min(1.0, math.min(3840 / math.max(raw.width, raw.height),
      2160 / math.min(raw.width, raw.height)));
  return Size((raw.width * scale / 2).floorToDouble() * 2,
      (raw.height * scale / 2).floorToDouble() * 2);
}

/// Compare both coordinate spaces because native monitor origins may be physical
/// while window_manager supplies logical window bounds on mixed-DPI desktops.
Map? selectPhysicalDisplay(List<dynamic> displays, Rect window, double dpr) {
  Map? best;
  double bestOverlap = -1;
  double bestLogicalOverlap = -1;
  for (final item in displays) {
    if (item is! Map) continue;
    final w = (item['w'] as num?)?.toDouble() ?? 0;
    final h = (item['h'] as num?)?.toDouble() ?? 0;
    if (!validPhysicalDisplay(Size(w, h))) continue;
    final x = (item['x'] as num?)?.toDouble() ?? 0;
    final y = (item['y'] as num?)?.toDouble() ?? 0;
    final physical = Rect.fromLTWH(x, y, w, h);
    double overlap(Rect monitor) {
      final r = monitor.intersect(window);
      return r.isEmpty ? 0 : r.width * r.height;
    }
    final logicalOverlap = overlap(Rect.fromLTWH(x / dpr, y / dpr, w / dpr, h / dpr));
    final score = math.max(overlap(physical), logicalOverlap);
    if (score > bestOverlap || (score == bestOverlap && logicalOverlap > bestLogicalOverlap)) {
      bestOverlap = score; bestLogicalOverlap = logicalOverlap; best = item;
    }
  }
  return bestOverlap > 0 ? best : null;
}
