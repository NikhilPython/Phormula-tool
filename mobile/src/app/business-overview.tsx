import { Fragment, useCallback, useEffect, useRef, useState } from "react";
import { ActivityIndicator, Alert, PanResponder, ScrollView, StyleSheet, TouchableOpacity, useWindowDimensions, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import * as DocumentPicker from "expo-document-picker";
import Svg, { Circle, ClipPath, Defs, G, Line, Path, Rect, Text as SvgText } from "react-native-svg";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { useLocalSearchParams } from "expo-router";
import { Text, TextInput } from "../components/typography";
import Heading from "../components/ui/Heading";
import Loader from "../components/ui/Loader";
import SegmentedToggle from "../components/ui/SegmentedToggle";
import PlanningSetupTab from "../components/businessOverview/PlanningSetupTab";
import { COLORS } from "../constants/colors";
import { API_BASE_URL } from "../constants/config";
import { useAuth } from "../services/auth/AuthContext";

type Profile = Record<string, any>;
type SalesPoint = { label: string; target: number; sales: number };
type ObjectivePoint = { month: string; growth_intent: string; profit_priority: string };

const ORANGE = "#ED9F50";
const SALES_GREY = "#CECBC7";
const OBJECTIVE_GREEN = "#97A95F";
const AXIS = "#D1D5DB";
const GRID = "#E5E7EB";
const LABEL = "#6B7280";

function smoothPath(points: Array<{ x: number; y: number }>) {
  if (!points.length) return "";
  return points.reduce<string>((path, point, index) => {
    if (index === 0) return `M ${point.x} ${point.y}`;
    const previous = points[index - 1];
    const dx = point.x - previous.x;
    return `${path} C ${previous.x + dx / 3} ${previous.y}, ${point.x - dx / 3} ${point.y}, ${point.x} ${point.y}`;
  }, "");
}

function compactNumber(value: number) {
  return Math.round(value).toLocaleString("en-GB");
}

function symbolFor(code: string) {
  return ({ GBP: "£", USD: "$", EUR: "€", CAD: "CA$", AUD: "A$", INR: "₹", AED: "د.إ", SAR: "﷼" } as Record<string, string>)[String(code || "GBP").toUpperCase()] || code || "£";
}

function levelFor(value: string, growth: boolean) {
  const normalized = String(value || "").toLowerCase().replace(/[_\s-]/g, "");
  if (growth) return normalized.includes("aggressive") ? 2 : normalized.includes("conservative") ? 0 : 1;
  return normalized.includes("sacrifice") || normalized.includes("conservative") ? 0 : normalized === "high" || normalized.includes("aggressive") ? 2 : 1;
}

function monthLabel(value: string) {
  const date = new Date(`${value}-01`);
  return `${date.toLocaleString("en-US", { month: "short" })}'${String(date.getFullYear()).slice(-2)}`;
}

function capitalizeWords(value: string) {
  return value.replace(/[_\s-]+/g, " ").replace(/\b\w/g, (letter) => letter.toUpperCase());
}

function monthKeyFor(date: Date) {
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}`;
}

function ChartTick({ x1, x2, y, label }: { x1: number; x2: number; y: number; label: string }) {
  return <>
    <Line x1={x1} y1={y} x2={x2} y2={y} stroke={GRID} strokeWidth={1} />
    <SvgText x={x1 - 5} y={y + 3} textAnchor="end" fontFamily="Lato" fontSize={9} fill={LABEL}>{label}</SvgText>
  </>;
}

function SalesLineChart({ data, width, currencySymbol }: { data: SalesPoint[]; width: number; currencySymbol: string }) {
  const height = 245;
  const left = 46; const right = 10; const top = 18; const bottom = 30;
  const plotWidth = Math.max(1, width - left - right);
  const plotHeight = height - top - bottom;
  // Keep endpoint markers and month labels inside the card's clipped bounds.
  const pointLeft = left + 4;
  const pointRight = width - right - 20;
  const pointWidth = Math.max(1, pointRight - pointLeft);
  const [zoom, setZoom] = useState(1);
  const [startIndex, setStartIndex] = useState(0);
  const [selectedIndex, setSelectedIndex] = useState<number | null>(null);
  const zoomRef = useRef(zoom);
  const startRef = useRef(startIndex);
  const countRef = useRef(data.length);
  const plotWidthRef = useRef(plotWidth);
  const gestureRef = useRef({ startDistance: 0, startZoom: 1, startIndex: 0 });
  zoomRef.current = zoom;
  startRef.current = startIndex;
  countRef.current = data.length;
  plotWidthRef.current = plotWidth;

  useEffect(() => {
    const initialSpan = Math.min(6, data.length);
    const initialZoom = initialSpan > 1 ? (data.length - 1) / (initialSpan - 1) : 1;
    const initialStart = Math.max(0, data.length - initialSpan);
    zoomRef.current = initialZoom;
    startRef.current = initialStart;
    setZoom(initialZoom);
    setStartIndex(initialStart);
  }, [data.length]);

  const distanceBetweenTouches = (touches: readonly { pageX: number; pageY: number }[]) => touches.length < 2 ? 0 : Math.hypot(touches[0].pageX - touches[1].pageX, touches[0].pageY - touches[1].pageY);
  const panResponder = useRef(PanResponder.create({
    onMoveShouldSetPanResponderCapture: (event, gesture) => event.nativeEvent.touches.length > 1 || (zoomRef.current > 1 && Math.abs(gesture.dx) > 3 && Math.abs(gesture.dx) > Math.abs(gesture.dy)),
    onPanResponderGrant: (event) => {
      gestureRef.current = { startDistance: distanceBetweenTouches(event.nativeEvent.touches), startZoom: zoomRef.current, startIndex: startRef.current };
    },
    onPanResponderMove: (event, gesture) => {
      const touches = event.nativeEvent.touches;
      const start = gestureRef.current;
      const count = countRef.current;
      if (touches.length > 1 && start.startDistance > 0) {
        const nextZoom = Math.max(1, Math.min(Math.max(1, count - 1), start.startZoom * distanceBetweenTouches(touches) / start.startDistance));
        const span = (count - 1) / nextZoom + 1;
        const nextStart = Math.min(Math.max(0, start.startIndex), Math.max(0, count - span));
        zoomRef.current = nextZoom; startRef.current = nextStart; setZoom(nextZoom); setStartIndex(nextStart); return;
      }
      if (zoomRef.current > 1) {
        const span = (count - 1) / zoomRef.current + 1;
        const maxStart = Math.max(0, count - span);
        const nextStart = Math.min(maxStart, Math.max(0, start.startIndex - gesture.dx / Math.max(1, plotWidthRef.current) * span));
        startRef.current = nextStart; setStartIndex(nextStart);
      }
    },
  })).current;

  const visibleSpan = data.length <= 1 ? 1 : (data.length - 1) / zoom + 1;
  const maxStart = Math.max(0, data.length - visibleSpan);
  const visibleStart = Math.min(maxStart, Math.max(0, startIndex));
  const visibleEnd = visibleStart + visibleSpan - 1;
  const maxValue = Math.max(1, ...data.map((point, index) => index >= visibleStart && index <= visibleEnd ? Math.max(point.target, point.sales) : 0));
  const magnitude = 10 ** Math.max(0, Math.floor(Math.log10(maxValue)) - 1);
  const axisMax = Math.ceil(maxValue / magnitude) * magnitude || 1;
  const x = (index: number) => pointLeft + (visibleSpan <= 1 ? pointWidth / 2 : ((index - visibleStart) / (visibleSpan - 1)) * pointWidth);
  const y = (value: number) => top + plotHeight - (value / axisMax) * plotHeight;
  const visibleIndices = data.map((_, index) => index).filter((index) => index >= visibleStart - 1 && index <= visibleEnd + 1);
  const targetPoints = visibleIndices.map((index) => ({ x: x(index), y: y(data[index].target) }));
  const salesPoints = visibleIndices.map((index) => ({ x: x(index), y: y(data[index].sales) }));
  const responderProps = panResponder.panHandlers;
  const tooltipWidth = Math.min(width - 16, 220);
  const tooltipLeft = selectedIndex === null ? 0 : Math.max(4, Math.min(width - tooltipWidth - 4, x(selectedIndex) > width - tooltipWidth - 12 ? x(selectedIndex) - tooltipWidth - 8 : x(selectedIndex) + 8));
  const tooltipTop = selectedIndex === null ? 0 : Math.max(3, Math.min(height - 70, y(data[selectedIndex]?.target ?? 0) - 70));
  return <View style={{ width, height, position: "relative" }} {...responderProps}><Svg width={width} height={height} viewBox={`0 0 ${width} ${height}`}>
    <Defs><ClipPath id="target-monthwise-clip"><Rect x={left} y={top} width={plotWidth} height={plotHeight} /></ClipPath></Defs>
    <SvgText x={11} y={top + plotHeight / 2} transform={`rotate(-90 11 ${top + plotHeight / 2})`} textAnchor="middle" fontFamily="Lato" fontSize={9} fill={LABEL}>{`(${currencySymbol})`}</SvgText>
    {Array.from({ length: 6 }, (_, index) => <ChartTick key={index} x1={left} x2={width - right} y={y(axisMax * index / 5)} label={compactNumber(axisMax * index / 5)} />)}
    <Line x1={left} y1={top + plotHeight} x2={width - right} y2={top + plotHeight} stroke={AXIS} strokeWidth={1} />
    <Path d={smoothPath(targetPoints)} clipPath="url(#target-monthwise-clip)" fill="none" stroke={ORANGE} strokeWidth={2} />
    <Path d={smoothPath(salesPoints)} clipPath="url(#target-monthwise-clip)" fill="none" stroke={SALES_GREY} strokeWidth={2} />
    <G clipPath="url(#target-monthwise-clip)">
      {targetPoints.map((point, index) => <Circle key={`target-${index}`} cx={point.x} cy={point.y} r={3} fill={ORANGE} onPress={() => setSelectedIndex(visibleIndices[index])} />)}
      {salesPoints.map((point, index) => <Circle key={`sales-${index}`} cx={point.x} cy={point.y} r={3} fill={SALES_GREY} onPress={() => setSelectedIndex(visibleIndices[index])} />)}
    </G>
    {visibleIndices.filter((index) => index >= visibleStart && index <= visibleEnd).map((index) => { const touchWidth = visibleSpan <= 1 ? pointWidth : pointWidth / (visibleSpan - 1); return <Rect key={`sales-hit-${index}`} x={Math.max(left, x(index) - touchWidth / 2)} y={top} width={Math.max(1, Math.min(width - right, x(index) + touchWidth / 2) - Math.max(left, x(index) - touchWidth / 2))} height={plotHeight} fill="rgba(0,0,0,0.01)" onPress={() => setSelectedIndex(index)} />; })}
    {data.map((point, index) => index >= visibleStart && index <= visibleEnd ? <SvgText key={`month-${index}`} x={x(index)} y={height - 6} textAnchor="middle" fontFamily="Lato" fontSize={9} fill={LABEL}>{point.label}</SvgText> : null)}
  </Svg>{selectedIndex !== null && data[selectedIndex] ? <View pointerEvents="none" style={[styles.boChartTooltip, { width: tooltipWidth, left: tooltipLeft, top: tooltipTop }]}><Text style={styles.boChartTooltipTitle}>{data[selectedIndex].label}</Text><View style={styles.boChartTooltipRow}><View style={[styles.boChartTooltipDot, { backgroundColor: ORANGE }]} /><Text style={styles.boChartTooltipText}>Target Set <Text style={styles.boChartTooltipValue}>{currencySymbol}{compactNumber(data[selectedIndex].target)}</Text></Text></View><View style={styles.boChartTooltipRow}><View style={[styles.boChartTooltipDot, { backgroundColor: SALES_GREY }]} /><Text style={styles.boChartTooltipText}>Monthwise Sales <Text style={styles.boChartTooltipValue}>{currencySymbol}{compactNumber(data[selectedIndex].sales)}</Text></Text></View></View> : null}</View>;
}

function ObjectiveLineChart({ data, width }: { data: ObjectivePoint[]; width: number }) {
  const height = 245;
  const left = 78; const right = 10; const top = 25; const bottom = 30;
  const plotWidth = Math.max(1, width - left - right);
  const plotHeight = height - top - bottom;
  const [zoom, setZoom] = useState(1);
  const [startIndex, setStartIndex] = useState(0);
  const [selectedIndex, setSelectedIndex] = useState<number | null>(null);
  const zoomRef = useRef(zoom);
  const startRef = useRef(startIndex);
  const countRef = useRef(data.length);
  const plotWidthRef = useRef(plotWidth);
  const gestureRef = useRef({ startDistance: 0, startZoom: 1, startIndex: 0 });
  zoomRef.current = zoom;
  startRef.current = startIndex;
  countRef.current = data.length;
  plotWidthRef.current = plotWidth;

  useEffect(() => {
    const initialSpan = Math.min(6, data.length);
    const initialZoom = initialSpan > 1 ? (data.length - 1) / (initialSpan - 1) : 1;
    const initialStart = Math.max(0, data.length - initialSpan);
    zoomRef.current = initialZoom;
    startRef.current = initialStart;
    setZoom(initialZoom);
    setStartIndex(initialStart);
  }, [data.length]);

  const distanceBetweenTouches = (touches: readonly { pageX: number; pageY: number }[]) => touches.length < 2 ? 0 : Math.hypot(touches[0].pageX - touches[1].pageX, touches[0].pageY - touches[1].pageY);
  const panResponder = useRef(PanResponder.create({
    onMoveShouldSetPanResponderCapture: (event, gesture) => event.nativeEvent.touches.length > 1 || (zoomRef.current > 1 && Math.abs(gesture.dx) > 3 && Math.abs(gesture.dx) > Math.abs(gesture.dy)),
    onPanResponderGrant: (event) => {
      gestureRef.current = { startDistance: distanceBetweenTouches(event.nativeEvent.touches), startZoom: zoomRef.current, startIndex: startRef.current };
    },
    onPanResponderMove: (event, gesture) => {
      const touches = event.nativeEvent.touches;
      const start = gestureRef.current;
      const count = countRef.current;
      if (touches.length > 1 && start.startDistance > 0) {
        const nextZoom = Math.max(1, Math.min(Math.max(1, count - 1), start.startZoom * distanceBetweenTouches(touches) / start.startDistance));
        const span = (count - 1) / nextZoom + 1;
        const nextStart = Math.min(Math.max(0, start.startIndex), Math.max(0, count - span));
        zoomRef.current = nextZoom; startRef.current = nextStart; setZoom(nextZoom); setStartIndex(nextStart); return;
      }
      if (zoomRef.current > 1) {
        const span = (count - 1) / zoomRef.current + 1;
        const maxStart = Math.max(0, count - span);
        const nextStart = Math.min(maxStart, Math.max(0, start.startIndex - gesture.dx / Math.max(1, plotWidthRef.current) * span));
        startRef.current = nextStart; setStartIndex(nextStart);
      }
    },
  })).current;
  const visibleSpan = data.length <= 1 ? 1 : (data.length - 1) / zoom + 1;
  const maxStart = Math.max(0, data.length - visibleSpan);
  const visibleStart = Math.min(maxStart, Math.max(0, startIndex));
  const visibleEnd = visibleStart + visibleSpan - 1;
  const x = (index: number) => left + (visibleSpan <= 1 ? plotWidth / 2 : ((index - visibleStart) / (visibleSpan - 1)) * plotWidth);
  const y = (level: number) => top + plotHeight - (level / 2) * plotHeight;
  const visibleIndices = data.map((_, index) => index).filter((index) => index >= visibleStart - 1 && index <= visibleEnd + 1);
  const profit = visibleIndices.map((index) => ({ x: x(index), y: y(levelFor(data[index].profit_priority, false)) }));
  const sale = visibleIndices.map((index) => ({ x: x(index), y: y(levelFor(data[index].growth_intent, true)) }));
  const levels = ["Conservative", "Balanced", "Aggressive"];
  const tooltipWidth = Math.min(width - 16, 220);
  const tooltipLeft = selectedIndex === null ? 0 : Math.max(4, Math.min(width - tooltipWidth - 4, x(selectedIndex) > width - tooltipWidth - 12 ? x(selectedIndex) - tooltipWidth - 8 : x(selectedIndex) + 8));
  const selectedLevel = selectedIndex === null ? 1 : levelFor(data[selectedIndex]?.growth_intent || "", true);
  const tooltipTop = selectedIndex === null ? 0 : Math.max(3, Math.min(height - 76, y(selectedLevel) - 76));
  return <View style={{ width, height, position: "relative" }} {...panResponder.panHandlers}><Svg width={width} height={height} viewBox={`0 0 ${width} ${height}`}>
    <Defs><ClipPath id="objective-mom-clip"><Rect x={left} y={top} width={plotWidth} height={plotHeight} /></ClipPath></Defs>
    {levels.map((label, level) => <Fragment key={label}>
      <Line x1={left} y1={y(level)} x2={width - right} y2={y(level)} stroke={GRID} strokeWidth={1} />
      <SvgText x={left - 7} y={y(level) + 3} textAnchor="end" fontFamily="Lato" fontSize={9} fill={LABEL}>{label}</SvgText>
    </Fragment>)}
    <Line x1={left} y1={top + plotHeight} x2={width - right} y2={top + plotHeight} stroke={AXIS} strokeWidth={1} />
    <SvgText x={12} y={top + plotHeight / 2} transform={`rotate(-90 12 ${top + plotHeight / 2})`} textAnchor="middle" fontFamily="Lato" fontSize={9} fill={LABEL}>Growth Rate</SvgText>
    <Path d={smoothPath(profit)} clipPath="url(#objective-mom-clip)" fill="none" stroke={OBJECTIVE_GREEN} strokeWidth={2} />
    <Path d={smoothPath(sale)} clipPath="url(#objective-mom-clip)" fill="none" stroke={ORANGE} strokeWidth={2} />
    <G clipPath="url(#objective-mom-clip)">
      {profit.map((point, index) => <Circle key={`profit-${index}`} cx={point.x} cy={point.y} r={3} fill={OBJECTIVE_GREEN} onPress={() => setSelectedIndex(visibleIndices[index])} />)}
      {sale.map((point, index) => <Circle key={`sale-${index}`} cx={point.x} cy={point.y} r={3} fill={ORANGE} onPress={() => setSelectedIndex(visibleIndices[index])} />)}
    </G>
    {visibleIndices.filter((index) => index >= visibleStart && index <= visibleEnd).map((index) => { const touchWidth = visibleSpan <= 1 ? plotWidth : plotWidth / (visibleSpan - 1); const hitLeft = Math.max(left, x(index) - touchWidth / 2); return <Rect key={`objective-hit-${index}`} x={hitLeft} y={top} width={Math.max(1, Math.min(width - right, x(index) + touchWidth / 2) - hitLeft)} height={plotHeight} fill="rgba(0,0,0,0.01)" onPress={() => setSelectedIndex(index)} />; })}
    {data.map((item, index) => index >= visibleStart && index <= visibleEnd ? <SvgText key={`month-${index}`} x={x(index)} y={height - 6} textAnchor="middle" fontFamily="Lato" fontSize={9} fill={LABEL}>{monthLabel(item.month)}</SvgText> : null)}
  </Svg>{selectedIndex !== null && data[selectedIndex] ? <View pointerEvents="none" style={[styles.boChartTooltip, { width: tooltipWidth, left: tooltipLeft, top: tooltipTop }]}><Text style={styles.boChartTooltipTitle}>{monthLabel(data[selectedIndex].month)}</Text><View style={styles.boChartTooltipRow}><View style={[styles.boChartTooltipDot, { backgroundColor: OBJECTIVE_GREEN }]} /><Text style={styles.boChartTooltipText}>Profit <Text style={styles.boChartTooltipValue}>{capitalizeWords(data[selectedIndex].profit_priority)}</Text></Text></View><View style={styles.boChartTooltipRow}><View style={[styles.boChartTooltipDot, { backgroundColor: ORANGE }]} /><Text style={styles.boChartTooltipText}>Sale <Text style={styles.boChartTooltipValue}>{capitalizeWords(data[selectedIndex].growth_intent)}</Text></Text></View></View> : null}</View>;
}

export default function BusinessOverviewScreen() {
  const routeParams=useLocalSearchParams<{tab?:string;section?:string;edit?:string;country?:string}>();
  const insets = useSafeAreaInsets();
  const { width: viewportWidth } = useWindowDimensions();
  const { token } = useAuth();
  const [profile, setProfile] = useState<Profile>({});
  const isMember = profile.is_member === true;
  const [activeOverviewTab, setActiveOverviewTab] = useState<"business_summary" | "planning_setup">(routeParams.tab === "planning_setup" ? "planning_setup" : "business_summary");
  const [summary, setSummary] = useState("");
  const [summaryDraft, setSummaryDraft] = useState("");
  const [website, setWebsite] = useState("");
  const [websiteDraft, setWebsiteDraft] = useState("");
  const [pptFileName, setPptFileName] = useState("");
  const [selectedPpt, setSelectedPpt] = useState<DocumentPicker.DocumentPickerAsset | null>(null);
  const [pptWasRemoved, setPptWasRemoved] = useState(false);
  const [journey, setJourney] = useState("");
  const [journeyLoading, setJourneyLoading] = useState(false);
  const [journeyError, setJourneyError] = useState("");
  const [salesHistory, setSalesHistory] = useState<SalesPoint[]>([]);
  const [objectiveHistory, setObjectiveHistory] = useState<ObjectivePoint[]>([]);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [extractingSummary, setExtractingSummary] = useState(false);
  const [editing, setEditing] = useState(false);
  const [error, setError] = useState("");

  const loadBusinessJourney = useCallback(async (country: string, date: Date) => {
    if (!token) return;
    setJourneyLoading(true);
    setJourneyError("");
    try {
      const month = date.toLocaleString("en-US", { month: "long" }).toLowerCase();
      const params = new URLSearchParams({ countryName: country, month, year: String(date.getFullYear()) });
      const response = await fetch(`${API_BASE_URL}/generate?${params}`, { headers: { Authorization: `Bearer ${token}` } });
      const result = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(result?.error || result?.details || "Failed to generate business journey.");
      setJourney(String(result?.business_journey || ""));
    } catch (journeyLoadError) {
      setJourneyError(journeyLoadError instanceof Error ? journeyLoadError.message : "Unable to load business journey.");
      setJourney("");
    } finally {
      setJourneyLoading(false);
    }
  }, [token]);

  const loadOverview = useCallback(async (signal?: AbortSignal) => {
    if (!token) { setLoading(false); setError("Authentication token is missing."); return; }
    try {
      setLoading(true);
      setError("");
      const profileResponse = await fetch(`${API_BASE_URL}/get_user_data`, {
        headers: { Accept: "application/json", Authorization: `Bearer ${token}` }, signal,
      });
      const profileData = await profileResponse.json().catch(() => ({}));
      if (!profileResponse.ok) throw new Error(profileData?.error || "Failed to load your account.");
      if (signal?.aborted) return;
      setProfile(profileData);

      const country = String(profileData.country || profileData.country_name || "uk").toLowerCase();
      const now = new Date();
      const month = monthKeyFor(now);
      const lastTwelveMonths = Array.from({ length: 12 }, (_, index) => {
        const date = new Date(now.getFullYear(), now.getMonth() - 11 + index, 1);
        return { month: date.toLocaleString("en-US", { month: "long" }), year: date.getFullYear(), label: `${date.toLocaleString("en-US", { month: "short" })}'${String(date.getFullYear()).slice(-2)}` };
      });
      const [salesResults, objectivesResponse] = await Promise.all([
        Promise.all(lastTwelveMonths.map(async ({ month: targetMonth, year, label }) => {
          try {
            const targetParams = new URLSearchParams({ country, month: targetMonth, year: String(year) });
            const response = await fetch(`${API_BASE_URL}/target-summary?${targetParams}`, { headers: { Authorization: `Bearer ${token}` }, signal });
            const data = await response.json().catch(() => ({}));
            return response.ok && data?.data ? {
              label,
              target: Number(data.data.target_sales || 0),
              sales: Number(data.data.net_sales_total || 0),
            } : null;
          } catch { return null; }
        })),
        fetch(`${API_BASE_URL}/objective?${new URLSearchParams({ country, all: "true" })}`, { headers: { Authorization: `Bearer ${token}` }, signal }).catch(() => null),
      ]);
      const objectivesData = await objectivesResponse?.json().catch(() => ({}));
      if (signal?.aborted) return;
      setSalesHistory(salesResults.filter((item): item is SalesPoint => item !== null));
      const sortedObjectives: ObjectivePoint[] = objectivesResponse?.ok && Array.isArray(objectivesData?.objectives) ? objectivesData.objectives : [];
      setObjectiveHistory(sortedObjectives.sort((a, b) => a.month.localeCompare(b.month)).slice(-12));
      const params = new URLSearchParams({ country, month });
      const summaryResponse = await fetch(`${API_BASE_URL}/analyze-website?${params}`, {
        headers: { Authorization: `Bearer ${token}` }, signal,
      });
      const summaryData = await summaryResponse.json().catch(() => ({}));
      if (signal?.aborted) return;
      const overview = summaryResponse.ok ? String(summaryData?.overview || "") : "";
      setSummary(overview);
      setSummaryDraft(overview);
      const savedWebsite = String(summaryData?.website || "");
      setWebsite(savedWebsite);
      setWebsiteDraft(savedWebsite);
      setPptFileName(String(summaryData?.ppt_file_name || ""));
      setSelectedPpt(null);
      setPptWasRemoved(false);

      if (overview) {
        setLoading(false);
        void loadBusinessJourney(country, now);
      } else {
        setJourney("");
        setJourneyError("");
        setJourneyLoading(false);
      }
    } catch (loadError) {
      if (!signal?.aborted) setError(loadError instanceof Error ? loadError.message : "Unable to load business overview.");
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, [token, loadBusinessJourney]);

  useEffect(() => {
    const controller = new AbortController();
    void loadOverview(controller.signal);
    return () => controller.abort();
  }, [loadOverview]);

  const cancelSummaryEdit = () => {
    setSummaryDraft(summary);
    setWebsiteDraft(website);
    setSelectedPpt(null);
    setPptWasRemoved(false);
    setEditing(false);
  };

  const pickPpt = async () => {
    try {
      const result = await DocumentPicker.getDocumentAsync({
        type: "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        copyToCacheDirectory: true,
        multiple: false,
      });
      if (result.canceled) return;
      const asset = result.assets[0];
      if (!asset?.name.toLowerCase().endsWith(".pptx")) {
        Alert.alert("Unsupported file", "Choose a PowerPoint presentation (.pptx) file.");
        return;
      }
      setSelectedPpt(asset);
      setPptWasRemoved(false);
    } catch (pickerError) {
      Alert.alert("Could not select file", pickerError instanceof Error ? pickerError.message : "Please try again.");
    }
  };

  const saveSummary = async () => {
    if (isMember) return;
    if (!token) return;
    const country = String(profile.country || profile.country_name || "uk").toLowerCase();
    const month = monthKeyFor(new Date());
    const businessContext = summaryDraft.trim();
    const websiteUrl = websiteDraft.trim();
    const pptNameToSave = selectedPpt?.name || (!pptWasRemoved ? pptFileName : "") || null;
    if (!businessContext && !websiteUrl && !selectedPpt) {
      Alert.alert("Business summary required", "Enter a business summary, website, or PPT file.");
      return;
    }
    try {
      setSaving(true);
      let nextBusinessContext = businessContext;
      if (!nextBusinessContext && (websiteUrl || selectedPpt)) {
        setExtractingSummary(true);
        const formData = new FormData();
        formData.append("country", country);
        formData.append("month", month);
        if (websiteUrl) formData.append("website", websiteUrl);
        if (selectedPpt) {
          formData.append("ppt", {
            uri: selectedPpt.uri,
            name: selectedPpt.name,
            type: selectedPpt.mimeType || "application/vnd.openxmlformats-officedocument.presentationml.presentation",
          } as any);
        }
        const analyzeResponse = await fetch(`${API_BASE_URL}/analyze-website`, {
          method: "POST",
          headers: { Authorization: `Bearer ${token}` },
          body: formData,
        });
        const analyzeResult = await analyzeResponse.json().catch(() => ({}));
        if (!analyzeResponse.ok) throw new Error(analyzeResult?.details || analyzeResult?.error || "Unable to extract your business summary.");
        nextBusinessContext = String(analyzeResult?.data?.overview || "").trim();
        if (!nextBusinessContext) throw new Error("No business context could be extracted. Try another website or PPT file.");
      }
      const response = await fetch(`${API_BASE_URL}/objective`, {
        method: "POST",
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
        body: JSON.stringify({ country, month, business_context: nextBusinessContext, website_url: websiteUrl || null, ppt_file_name: pptNameToSave }),
      });
      const result = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(result?.error || "Failed to save business summary.");
      setSummary(nextBusinessContext);
      setSummaryDraft(nextBusinessContext);
      setWebsite(websiteUrl);
      setWebsiteDraft(websiteUrl);
      setPptFileName(pptNameToSave || "");
      setSelectedPpt(null);
      setPptWasRemoved(false);
      setEditing(false);
      setJourney("");
      setJourneyError("");
      void loadBusinessJourney(country, new Date());
    } catch (saveError) {
      Alert.alert("Could not save", saveError instanceof Error ? saveError.message : "Please try again.");
    } finally { setSaving(false); setExtractingSummary(false); }
  };


  return (
    <ScrollView style={styles.screen} contentContainerStyle={[styles.content, { paddingTop: Math.max(insets.top + 12, 24) }]} keyboardShouldPersistTaps="handled">
      <Heading variant="screen">Business Overview</Heading>
      <Text style={styles.pageSubtitle}>Your Business Summary, Journey and Performance Insights.</Text>
      <View style={styles.overviewTabWrap}>
        <SegmentedToggle
          value={activeOverviewTab}
          options={[
            { value: "business_summary" as const, label: "Business Summary" },
            { value: "planning_setup" as const, label: "Planning and Setup" },
          ]}
          onChange={setActiveOverviewTab}
        />
      </View>

      {loading ? <View style={styles.center}><Loader size={128} label="Loading Business Overview…" /></View> : error ? (
        <View style={styles.card}><Text style={styles.errorText}>{error}</Text><TouchableOpacity style={styles.retryButton} onPress={() => void loadOverview()}><Text style={styles.retryText}>Try again</Text></TouchableOpacity></View>
      ) : activeOverviewTab === "planning_setup" ? (
        <PlanningSetupTab profile={profile} token={token} initialSection={routeParams.section === "thresholds" ? "thresholds" : "objectives"} startInEditMode={routeParams.edit === "1"} initialCountry={routeParams.country} />
      ) : (
        <View style={styles.stack}>
          <View style={[styles.card, styles.summaryCard]}>
            <View style={styles.cardHeader}>
              <View style={styles.headingCopy}><Text style={styles.sectionTitle}>Business Summary</Text></View>
              {editing ? <View style={styles.summaryHeaderActions}>
                <TouchableOpacity accessibilityRole="button" accessibilityLabel="Save business summary" disabled={saving} onPress={() => void saveSummary()} style={[styles.summaryIconButton, styles.saveIconButton, saving && styles.disabledButton]}>
                  {saving ? <ActivityIndicator size="small" color={COLORS.white} /> : <Ionicons name="checkmark" size={19} color={COLORS.white} />}
                </TouchableOpacity>
                <TouchableOpacity accessibilityRole="button" accessibilityLabel="Cancel business summary edit" disabled={saving} onPress={cancelSummaryEdit} style={[styles.summaryIconButton, styles.cancelIconButton]}>
                  <Ionicons name="close" size={18} color="#414042" />
                </TouchableOpacity>
              </View> : !isMember ? <TouchableOpacity accessibilityRole="button" onPress={() => { setSummaryDraft(summary); setWebsiteDraft(website); setSelectedPpt(null); setPptWasRemoved(false); setEditing(true); }} style={styles.editButton}><Ionicons name="create-outline" size={18} color={COLORS.darkText} /></TouchableOpacity> : null}
            </View>
            {editing ? <View style={styles.summaryEditContent}>
              <Text style={styles.characterLimit}>Max 250 characters</Text>
              <TextInput multiline maxLength={250} textAlignVertical="top" value={summaryDraft} onChangeText={setSummaryDraft} placeholder="Describe your business context…" style={styles.summaryInput} />
              <View style={styles.extractDivider}><View style={styles.dividerLine} /><Text style={styles.dividerText}>OR AUTO-EXTRACT YOUR BUSINESS SUMMARY</Text><View style={styles.dividerLine} /></View>
              <View style={[styles.extractFields, viewportWidth >= 680 && styles.extractFieldsWide]}>
                <View style={styles.extractField}>
                  <Text style={styles.inputLabel}>Website</Text>
                  <View style={styles.websiteInputWrap}>
                    <Ionicons name="globe-outline" size={17} color={COLORS.mutedText} />
                    <TextInput value={websiteDraft} onChangeText={setWebsiteDraft} placeholder="https://yourwebsite.com" keyboardType="url" autoCapitalize="none" autoCorrect={false} style={styles.websiteInput} />
                  </View>
                </View>
                <View style={styles.extractField}>
                  <Text style={styles.inputLabel}>Files</Text>
                  <View style={styles.filePickerRow}>
                    <TouchableOpacity accessibilityRole="button" onPress={() => void pickPpt()} style={styles.uploadButton}>
                      <Text style={styles.uploadButtonText}>Upload PPT</Text>
                    </TouchableOpacity>
                    <View style={styles.fileNameWrap}>
                      <Text numberOfLines={1} ellipsizeMode="middle" style={styles.fileNameText}>{selectedPpt?.name || (!pptWasRemoved ? pptFileName : "") || "No file selected"}</Text>
                      {(selectedPpt || (pptFileName && !pptWasRemoved)) ? <TouchableOpacity accessibilityRole="button" accessibilityLabel="Remove selected PPT" onPress={() => { setSelectedPpt(null); setPptWasRemoved(true); }}><Ionicons name="close-circle" size={17} color={COLORS.mutedText} /></TouchableOpacity> : null}
                    </View>
                  </View>
                </View>
              </View>
            </View> : summary ? <Text style={styles.bodyText}>{summary}</Text> : <Text style={styles.emptyText}>Example:
              Our business primarily sells premium skincare products across Amazon US and Shopify.
              We focus on maintaining strong margins while scaling revenue through ads and organic ranking.
              Inventory turnover is critical for us due to product shelf life, so clearing slow-moving SKUs
              while maintaining bestseller stock is a key priority.</Text>}
            {extractingSummary ? <View style={styles.summaryLoaderOverlay}><Loader size={128} label="Generating Business Summary…" /></View> : null}
          </View>

          <View style={[styles.card, styles.journeyCard]}>
            <View style={styles.cardHeader}><View style={styles.headingCopy}><Text style={styles.sectionTitle}>Business Journey</Text></View></View>
            {journeyError ? <Text style={styles.errorText}>{journeyError}</Text> : journey ? <Text style={styles.bodyText}>{journey}</Text> : <Text style={styles.emptyText}>Business Journey will generate after Business Summary is available.</Text>}
            {journeyLoading ? <View style={styles.journeyLoaderOverlay}><Loader size={128} label="Generating Business Journey…" /></View> : null}
          </View>

          <View style={styles.card}>
            <View style={styles.chartHeader}><Text style={styles.chartTitle}>Target vs Monthwise Sales</Text></View>
            {salesHistory.length ? <>
              <View style={styles.chartLegend}><View style={[styles.legendDot, { backgroundColor: ORANGE }]} /><Text style={styles.legendText}>Target Set</Text><View style={[styles.legendDot, { backgroundColor: SALES_GREY }]} /><Text style={styles.legendText}>Monthwise Sales</Text></View>
              <SalesLineChart data={salesHistory} width={Math.max(viewportWidth - 64, 1)} currencySymbol={symbolFor(profile.homeCurrency)} />
            </> : <Text style={styles.emptyText}>No monthly sales data is available yet.</Text>}
          </View>
          <View style={styles.card}>
            <View style={styles.chartHeader}><Text style={styles.chartTitle}>Objective MoM</Text></View>
            {objectiveHistory.length ? <>
              <View style={styles.chartLegend}><View style={[styles.legendDot, { backgroundColor: OBJECTIVE_GREEN }]} /><Text style={styles.legendText}>Profit</Text><View style={[styles.legendDot, { backgroundColor: ORANGE }]} /><Text style={styles.legendText}>Sale</Text></View>
              <ObjectiveLineChart data={objectiveHistory} width={Math.max(viewportWidth - 64, 1)} />
            </> : <Text style={styles.emptyText}>No monthly objective data is available yet.</Text>}
          </View>
        </View>
      )}
      <View style={{ height: 36 }} />
    </ScrollView>
  );
}

const styles = StyleSheet.create({
  screen: { flex: 1, backgroundColor: COLORS.bgApp }, content: { padding: 16, paddingBottom: 32 },
  pageSubtitle: { color: COLORS.mutedText, fontSize: 14, lineHeight: 20, marginTop: 5, marginBottom: 18 }, stack: { gap: 14 },
  overviewTabWrap: { marginBottom: 16 },
  card: { gap: 15, padding: 16, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 17, backgroundColor: COLORS.bgCard },
  summaryCard: { position: "relative", overflow: "hidden" }, journeyCard: { position: "relative", overflow: "hidden" }, summaryLoaderOverlay: { ...StyleSheet.absoluteFill, zIndex: 20, alignItems: "center", justifyContent: "center", backgroundColor: "rgba(255,255,255,0.82)" }, journeyLoaderOverlay: { ...StyleSheet.absoluteFill, zIndex: 20, alignItems: "center", justifyContent: "center", backgroundColor: "rgba(255,255,255,0.82)" },
  cardHeader: { minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 12, paddingBottom: 13, borderBottomWidth: 1, borderBottomColor: COLORS.borderLine },
  headingCopy: { flex: 1, gap: 4 }, sectionTitle: { color: COLORS.darkText, fontSize: 16, fontWeight: "700" }, sectionSubtitle: { color: COLORS.mutedText, fontSize: 12, lineHeight: 17 },
  editButton: { width: 34, height: 34, alignItems: "center", justifyContent: "center", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8 }, editText: { color: COLORS.green, fontSize: 12, fontWeight: "700" },
  bodyText: { color: COLORS.darkText, fontSize: 14, lineHeight: 21 }, emptyText: { color: COLORS.mutedText, fontSize: 13, lineHeight: 19, fontStyle: "italic" },
  chartHeader: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8, paddingBottom: 13, borderBottomWidth: 1, borderBottomColor: COLORS.borderLine }, chartTitle: { flex: 1, color: "#37455F", fontSize: 15, fontWeight: "700" },
  chartLegend: { flexDirection: "row", alignItems: "center", gap: 7 }, legendDot: { width: 9, height: 9, borderRadius: 0 }, legendText: { color: COLORS.mutedText, fontSize: 11, marginRight: 8 },
  boChartTooltip: { position: "absolute", zIndex: 5, minHeight: 58, paddingHorizontal: 10, paddingVertical: 7, borderWidth: 1, borderColor: "#D9D9D9", borderRadius: 7, backgroundColor: COLORS.white, shadowColor: COLORS.black, shadowOpacity: 0.16, shadowRadius: 5, shadowOffset: { width: 0, height: 2 }, elevation: 5 },
  boChartTooltipTitle: { color: COLORS.mutedText, fontSize: 10, marginBottom: 3 }, boChartTooltipRow: { flexDirection: "row", alignItems: "center", gap: 5 }, boChartTooltipDot: { width: 7, height: 7, borderRadius: 4 }, boChartTooltipText: { flex: 1, color: COLORS.mutedText, fontSize: 10 }, boChartTooltipValue: { color: COLORS.darkText, fontWeight: "700" },
  summaryHeaderActions: { flexDirection: "row", alignItems: "center", gap: 8 }, summaryIconButton: { width: 38, height: 36, borderRadius: 10, alignItems: "center", justifyContent: "center" }, saveIconButton: { backgroundColor: "#37455F" }, cancelIconButton: { backgroundColor: COLORS.white, borderWidth: 1, borderColor: "#D7DDE6" },
  summaryEditContent: { gap: 10 }, characterLimit: { color: COLORS.mutedText, fontSize: 10, textAlign: "right" },
  summaryInput: { minHeight: 128, padding: 12, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 10, color: COLORS.darkText, fontSize: 14, lineHeight: 20, backgroundColor: "#FCFDFC" },
  extractDivider: { flexDirection: "row", alignItems: "center", gap: 8, marginVertical: 10 }, dividerLine: { height: 1, flex: 1, backgroundColor: COLORS.borderLine }, dividerText: { color: COLORS.mutedText, fontSize: 9, letterSpacing: 0.6 },
  extractFields: { gap: 14 }, extractFieldsWide: { flexDirection: "row" }, extractField: { flex: 1, minWidth: 0, gap: 7 }, inputLabel: { color: COLORS.darkText, fontSize: 11 },
  websiteInputWrap: { minHeight: 44, flexDirection: "row", alignItems: "center", gap: 9, paddingHorizontal: 11, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 10, backgroundColor: COLORS.bgCard }, websiteInput: { flex: 1, minWidth: 0, paddingVertical: 8, color: COLORS.darkText, fontSize: 12 },
  filePickerRow: { minHeight: 44, flexDirection: "row", alignItems: "center", gap: 10, paddingHorizontal: 8, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 10, backgroundColor: COLORS.bgCard }, uploadButton: { paddingHorizontal: 11, paddingVertical: 8, borderRadius: 8, backgroundColor: "#F1F3F2" }, uploadButtonText: { color: COLORS.darkText, fontSize: 11, fontWeight: "600" }, fileNameWrap: { flex: 1, minWidth: 0, flexDirection: "row", alignItems: "center", gap: 6 }, fileNameText: { flex: 1, minWidth: 0, color: COLORS.mutedText, fontSize: 11 },
  actions: { flexDirection: "row", justifyContent: "flex-end", gap: 9 }, primaryButton: { minHeight: 42, minWidth: 120, paddingHorizontal: 14, borderRadius: 11, backgroundColor: COLORS.green, alignItems: "center", justifyContent: "center" }, secondaryButton: { minHeight: 42, minWidth: 90, paddingHorizontal: 14, borderRadius: 11, borderWidth: 1, borderColor: COLORS.lightGray, alignItems: "center", justifyContent: "center" }, disabledButton: { opacity: 0.6 }, primaryText: { color: COLORS.white, fontSize: 13, fontWeight: "700" }, secondaryText: { color: COLORS.green, fontSize: 13, fontWeight: "700" },
  center: { padding: 40, alignItems: "center", gap: 12 }, helper: { color: COLORS.mutedText, fontSize: 13, lineHeight: 19 }, errorText: { color: COLORS.red, fontSize: 13 }, retryButton: { alignSelf: "flex-start", paddingHorizontal: 14, paddingVertical: 10, borderRadius: 10, backgroundColor: COLORS.green }, retryText: { color: COLORS.white, fontSize: 13, fontWeight: "700" },
});
