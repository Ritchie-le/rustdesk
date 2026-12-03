import 'dart:ui';
import 'package:flutter_test/flutter_test.dart';
import 'package:flutter_hbb/utils/physical_resolution.dart';

void main() {
  test('invalid metrics cannot create a synthetic 720p request', () {
    expect(fitPhysicalDisplay(Size.zero), isNull);
    expect(fitPhysicalDisplay(const Size(640, 1)), isNull);
  });
  test('portrait and ultrawide remain proportional without upscaling', () {
    expect(fitPhysicalDisplay(const Size(1080, 1920)), const Size(1080, 1920));
    expect(fitPhysicalDisplay(const Size(5120, 1440)), const Size(3840, 1080));
    expect(fitPhysicalDisplay(const Size(800, 600)), const Size(800, 600));
  });
  test('window overlap chooses its monitor in either coordinate space', () {
    final displays = [
      {'x': 0, 'y': 0, 'w': 1920, 'h': 1080},
      {'x': 1920, 'y': 0, 'w': 2560, 'h': 1440},
    ];
    expect(selectPhysicalDisplay(displays, const Rect.fromLTWH(2000, 100, 600, 500), 1)?['w'], 2560);
    expect(selectPhysicalDisplay(displays, const Rect.fromLTWH(1400, 100, 400, 400), 2)?['w'], 2560);
    expect(selectPhysicalDisplay([{'x':0,'y':0,'w':0,'h':0}], Rect.zero, 1), isNull);
  });
}
