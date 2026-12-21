import React, { useState } from "react";
import { PanResponder, StyleSheet, View } from "react-native";
import { Text, TextInput } from "../typography";
import { COLORS } from "../../constants/colors";

type Props = {
  label: string;
  value: number;
  max: number;
  step: number;
  prefix?: string;
  suffix?: string;
  color: string;
  onChange: (value: number) => void;
};

export default function ScenarioSliderCard({ label, value, max, step, prefix, suffix, color, onChange }: Props) {
  const trackWidth = React.useRef(1);
  const trackLeft = React.useRef(0);
  const trackRef = React.useRef<any>(null);
  const precision = step >= 1 ? 0 : Math.min(6, Math.max(0, String(step).split(".")[1]?.length ?? 0));
  const sliderMax = Math.max(max, value, step);
  const latest = React.useRef({ sliderMax, step, precision, onChange });
  latest.current = { sliderMax, step, precision, onChange };
  const ratio = sliderMax > 0 ? Math.max(0, Math.min(1, value / sliderMax)) : 0;
  const sliderResponder = React.useMemo(() => PanResponder.create({
    onStartShouldSetPanResponder: () => true,
    onMoveShouldSetPanResponder: (_event, gesture) => Math.abs(gesture.dx) > Math.abs(gesture.dy),
    onPanResponderGrant: (event) => {
      const { sliderMax: currentMax, step: currentStep, precision: currentPrecision, onChange: change } = latest.current;
      const ratioAtTouch = Math.max(0, Math.min(1, (event.nativeEvent.pageX - trackLeft.current) / trackWidth.current));
      const raw = ratioAtTouch * currentMax;
      change(currentStep >= 1 ? Math.round(raw) : Number((Math.round(raw / currentStep) * currentStep).toFixed(currentPrecision)));
    },
    onPanResponderMove: (_event, gesture) => {
      const { sliderMax: currentMax, step: currentStep, precision: currentPrecision, onChange: change } = latest.current;
      const ratioAtFinger = Math.max(0, Math.min(1, (gesture.moveX - trackLeft.current) / trackWidth.current));
      const raw = ratioAtFinger * currentMax;
      change(currentStep >= 1 ? Math.round(raw) : Number((Math.round(raw / currentStep) * currentStep).toFixed(currentPrecision)));
    },
    onPanResponderTerminationRequest: () => false,
    onShouldBlockNativeResponder: () => true,
  }), []);

  return <View style={[styles.card, { borderColor: color }]}>
    <Text style={styles.label} numberOfLines={2}>{label}</Text>
    <View style={styles.inputWrap}>
      {prefix ? <Text style={styles.affix}>{prefix}</Text> : null}
      <TextInput accessibilityLabel={label} value={String(value)} onChangeText={(text) => {
        if (text === "") { onChange(0); return; }
        const parsed = Number(text);
        if (Number.isFinite(parsed) && parsed >= 0) {
          const bounded = Math.max(0, parsed);
          onChange(step >= 1 ? Math.round(bounded) : Number((Math.round(bounded / step) * step).toFixed(precision)));
        }
      }} keyboardType="decimal-pad" style={styles.input} />
      {suffix ? <Text style={styles.affix}>{suffix}</Text> : null}
    </View>
    <View style={styles.sliderBlock}>
      <View ref={trackRef} style={styles.trackWrap} onLayout={(event) => {
        trackWidth.current = Math.max(1, event.nativeEvent.layout.width);
        trackRef.current?.measureInWindow((x: number) => { trackLeft.current = x; });
      }}>
        <View style={styles.track} />
        <View style={[styles.trackFill, { width: `${ratio * 100}%`, backgroundColor: color }]} />
        <View style={[styles.thumb, { left: `${ratio * 100}%`, backgroundColor: color }]} />
        <View style={styles.touchTrack} {...sliderResponder.panHandlers} />
      </View>
      <View style={styles.rangeLabels}><Text style={styles.rangeEnd}>{prefix || ""}0{suffix || ""}</Text><Text style={styles.rangeEnd}>{prefix || ""}{Math.round(sliderMax).toLocaleString("en-US")}{suffix || ""}</Text></View>
    </View>
  </View>;
}

const styles = StyleSheet.create({
  card: { width: "48%", minHeight: 112, justifyContent: "flex-start", paddingVertical: 12, paddingHorizontal: 12, backgroundColor: COLORS.bgCard, borderWidth: 1, borderTopWidth: 4, borderColor: COLORS.lightGray, borderRadius: 12, gap: 8 },
  label: { color: COLORS.mutedText, fontSize: 11, fontWeight: "700", letterSpacing: 0.4 },
  inputWrap: { minHeight: 30, flexDirection: "row", alignItems: "center", gap: 4, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8, paddingHorizontal: 8, backgroundColor: "#F7F9F8" },
  input: { flex: 1, minWidth: 0, color: COLORS.darkText, fontSize: 14, fontWeight: "700", paddingVertical: 1 },
  affix: { color: COLORS.mutedText, fontSize: 10 },
  sliderBlock: { width: "100%" },
  rangeLabels: { width: "100%", flexDirection: "row", justifyContent: "space-between", gap: 4, marginTop: 2 },
  rangeEnd: { color: COLORS.mutedText, fontSize: 8 },
  trackWrap: { width: "100%", height: 22, justifyContent: "center" },
  track: { position: "absolute", left: 0, right: 0, height: 4, borderRadius: 3, backgroundColor: "#E2E8E5" },
  trackFill: { position: "absolute", left: 0, height: 4, borderRadius: 3 },
  thumb: { position: "absolute", width: 14, height: 14, borderRadius: 7, marginLeft: -7, borderWidth: 2, borderColor: COLORS.white },
  touchTrack: { position: "absolute", top: 0, right: 0, bottom: 0, left: 0 },
});
