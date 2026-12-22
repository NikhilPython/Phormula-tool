import React, { useCallback, useEffect, useRef, useState } from "react";
import {
  ActivityIndicator,
  Animated,
  Easing,
  Image,
  Modal,
  Pressable,
  ScrollView,
  StyleSheet,
  TouchableOpacity,
  View,
  useWindowDimensions,
} from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useFocusEffect, useRouter } from "expo-router";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import { useAuth } from "../../services/auth/AuthContext";
import { useUserProfile } from "../../services/auth/useUserProfile";
import { memberDashboardViews, memberCountryAccess } from "../../services/auth/memberAccess";
import { useSidebarDrawer, type DashboardTab } from "./SidebarDrawerContext";
import {
  fetchAvailableMtdViews,
  type MtdView,
} from "../../services/dashboard/dashboardApi";

type AppSidebarProps = {
  selectedCountry: MtdView;
  onCountryChange: (country: MtdView) => void;
  activeItem?: string;
  activeSection?: string;
  onDashboardTabChange?: (tab: DashboardTab) => void;
};

const COUNTRY_LABEL: Record<MtdView, string> = {
  global: "Global Snapshot",
  uk: "Amazon UK",
  us: "Amazon US",
  ca: "Amazon CA",
};

const SIDEBAR_SECTIONS = [
  { title: "LIVE DASHBOARD", items: ["Business Scenario", "MTD Sales", "P&L Breakdown", "Inventory Insights"] },
  { title: "FINANCIAL METRICS", items: ["Finance Dashboard"] },
  { title: "WHAT-IF SIMULATOR", items: ["What-If Simulator"] },
  { title: "CUSTOMER REVIEWS", items: ["Customer Reviews"] },
  // { title: "CURRENT INVENTORY", items: ["Inventory Insights", "SKU Information", "Recon Table", "Lost vs Compensation", "Expense Reconciliation"] },
];
const MEMBER_INTELLIGENCE_SECTION = { title: "BUSINESS INTELLIGENCE", items: ["AI Insights", "Inventory Forecast", "P&L Forecast"] };

const SECTION_MODULE: Record<string, string> = {
  "LIVE DASHBOARD": "LIVE_DASHBOARD",
  "FINANCIAL METRICS": "FINANCE_DASHBOARDS",
  "WHAT-IF SIMULATOR": "INVENTORY_PLANNING",
  "CUSTOMER REVIEWS": "CUSTOMER_REVIEWS",
  "BUSINESS INTELLIGENCE": "BUSINESS_INTELLIGENCE",
};

const SECTION_ICONS: Record<string, keyof typeof Ionicons.glyphMap> = {
  "LIVE DASHBOARD": "speedometer-outline",
  "FINANCIAL METRICS": "stats-chart-outline",
  "WHAT-IF SIMULATOR": "cube-outline",
  "CUSTOMER REVIEWS": "chatbubbles-outline",
  "BUSINESS INTELLIGENCE": "bulb-outline",
};

const phormulaLogo = require("../../../assets/images/phormula-logo.png");

function toTitleCase(value: string) {
  return value.split(" ").map((part) => part === "P&L"
    ? part
    : `${part.charAt(0)}${part.slice(1).toLowerCase()}`
  ).join(" ");
}

export default function AppSidebar({
  selectedCountry,
  onCountryChange,
  activeItem = "MTD Sales",
  activeSection = "LIVE DASHBOARD",
  onDashboardTabChange,
}: AppSidebarProps) {
  const { token } = useAuth();
  const profile = useUserProfile();
  const router = useRouter();
  const isMember = profile?.is_member === true;
  const allowedModules = memberCountryAccess(profile)[selectedCountry.toUpperCase()] ?? [];
  const accessibleSections = isMember
    ? [...SIDEBAR_SECTIONS, MEMBER_INTELLIGENCE_SECTION].filter((section) => allowedModules.includes(SECTION_MODULE[section.title]))
    : SIDEBAR_SECTIONS;
  const visibleSections = selectedCountry === "global"
    ? accessibleSections.filter((section) => section.title !== "CUSTOMER REVIEWS")
    : accessibleSections;
  const { isOpen, open, close, setDashboardTabTarget } = useSidebarDrawer();
  const [isFocused, setIsFocused] = useState(false);
  useFocusEffect(useCallback(() => {
    setIsFocused(true);
    return () => {
      setIsFocused(false);
      close();
    };
  }, [close]));
  const { width: windowWidth } = useWindowDimensions();
  const panelWidth = Math.min(280, windowWidth * 0.82);
  const panelTranslateX = useRef(new Animated.Value(panelWidth)).current;
  const backdropOpacity = useRef(new Animated.Value(0)).current;
  const isClosingRef = useRef(false);
  const [isCountryDropdownOpen, setIsCountryDropdownOpen] = useState(false);
  const [availableCountries, setAvailableCountries] = useState<MtdView[]>([]);
  const [countriesLoading, setCountriesLoading] = useState(true);
  const [hoveredItem, setHoveredItem] = useState<string | null>(null);
  const [openSections, setOpenSections] = useState<Record<string, boolean>>({
    "LIVE DASHBOARD": true,
    "FINANCIAL METRICS": true,
    "WHAT-IF SIMULATOR": true,
    "CUSTOMER REVIEWS": true,
  });

  useEffect(() => {
    if (!isOpen || !isFocused) return;
    isClosingRef.current = false;
    panelTranslateX.setValue(panelWidth);
    backdropOpacity.setValue(0);
    Animated.parallel([
      Animated.timing(panelTranslateX, {
        toValue: 0,
        duration: 280,
        easing: Easing.out(Easing.cubic),
        useNativeDriver: true,
      }),
      Animated.timing(backdropOpacity, {
        toValue: 1,
        duration: 230,
        useNativeDriver: true,
      }),
    ]).start();
  }, [isOpen, isFocused, panelWidth, panelTranslateX, backdropOpacity]);

  const closeSidebar = useCallback(() => {
    if (!isOpen || isClosingRef.current) return;
    isClosingRef.current = true;
    Animated.parallel([
      Animated.timing(panelTranslateX, {
        toValue: panelWidth,
        duration: 220,
        easing: Easing.in(Easing.cubic),
        useNativeDriver: true,
      }),
      Animated.timing(backdropOpacity, {
        toValue: 0,
        duration: 180,
        useNativeDriver: true,
      }),
    ]).start(({ finished }) => {
      isClosingRef.current = false;
      if (finished) close();
    });
  }, [isOpen, close, panelWidth, panelTranslateX, backdropOpacity]);

  useEffect(() => {
    if (isMember) {
      setAvailableCountries(memberDashboardViews(profile));
      setCountriesLoading(false);
      return;
    }
    if (!token) {
      setCountriesLoading(false);
      return;
    }
    const controller = new AbortController();
    void fetchAvailableMtdViews(token, controller.signal)
      .then((countries) => {
        if (!controller.signal.aborted) setAvailableCountries(countries);
      })
      .catch(() => {
        if (!controller.signal.aborted) setAvailableCountries(["global"]);
      })
      .finally(() => {
        if (!controller.signal.aborted) setCountriesLoading(false);
      });
    return () => controller.abort();
  }, [token, profile, isMember]);

  return (
    <>
      <TouchableOpacity
        accessibilityRole="button"
        accessibilityLabel="Open country sidebar"
        style={styles.menuButton}
        onPress={open}
      >
        <Ionicons name="menu-outline" size={25} color={COLORS.darkText} />
      </TouchableOpacity>

      <Modal
        visible={isOpen && isFocused}
        transparent
        animationType="none"
        onRequestClose={closeSidebar}
        statusBarTranslucent
      >
        <View
          style={styles.overlay}
          onStartShouldSetResponderCapture={(event) =>
            event.nativeEvent.pageX < windowWidth - panelWidth
          }
          onResponderRelease={closeSidebar}
        >
          <Animated.View
            pointerEvents="none"
            style={[StyleSheet.absoluteFill, styles.backdrop, { opacity: backdropOpacity }]}
          />
          <Animated.View style={[styles.panel, { transform: [{ translateX: panelTranslateX }] }]}>
            <View style={styles.header}>
              <View style={{ flex: 1, alignItems: "center" }}>
                <Image
                  source={phormulaLogo}
                  resizeMode="contain"
                  accessibilityLabel="Phormula"
                  style={styles.brandLogo}
                />
              </View>
            </View>

            <View style={styles.platformHeading}>
              <Ionicons name="location-outline" size={17} color={COLORS.green} />
              <Text style={styles.platformLabel}>PLATFORM</Text>
            </View>
            <View style={styles.countryDropdownWrap}>
              <TouchableOpacity
                accessibilityRole="button"
                accessibilityLabel="Select platform"
                accessibilityState={{ expanded: isCountryDropdownOpen }}
                style={styles.countryDropdownButton}
                onPress={() => setIsCountryDropdownOpen((open) => !open)}
              >
                <View style={styles.countryDropdownLabelGroup}>
                  <Text style={styles.countryDropdownLabel}>{COUNTRY_LABEL[selectedCountry]}</Text>
                </View>
                <Ionicons
                  name={isCountryDropdownOpen ? "chevron-up" : "chevron-down"}
                  size={17}
                  color={COLORS.green}
                />
              </TouchableOpacity>
              {isCountryDropdownOpen ? (
                <View style={styles.countryDropdownMenu}>
                  {countriesLoading ? (
                    <View style={styles.loadingRow}>
                      <ActivityIndicator color={COLORS.green} />
                      <Text style={styles.loadingText}>Loading countries…</Text>
                    </View>
                  ) : availableCountries.length === 0 ? (
                    <Text style={styles.loadingText}>No countries available</Text>
                  ) : availableCountries.map((country) => {
                    const selected = country === selectedCountry;
                    return (
                      <TouchableOpacity
                        key={country}
                        accessibilityRole="button"
                        accessibilityState={{ selected }}
                        style={[styles.countryOption, selected && styles.countryOptionSelected]}
                        onPress={() => {
                          setIsCountryDropdownOpen(false);
                          closeSidebar();
                          if (country !== selectedCountry) onCountryChange(country);
                        }}
                      >
                        <Text style={[styles.countryOptionText, selected && styles.countryOptionTextSelected]}>
                          {COUNTRY_LABEL[country]}
                        </Text>
                        {selected ? <Ionicons name="checkmark" size={17} color={COLORS.green} /> : null}
                      </TouchableOpacity>
                    );
                  })}
                </View>
              ) : null}
            </View>

            <ScrollView style={styles.menuScroll} showsVerticalScrollIndicator={false}>
              {visibleSections.map((section) => (
                <View key={section.title} style={styles.section}>
                  <Pressable
                    accessibilityRole="button"
                    accessibilityState={{ expanded: !!openSections[section.title] }}
                    style={({ pressed }) => [styles.sectionHeading, pressed && styles.sectionHeadingPressed]}
                    onPress={() => setOpenSections((current) => ({
                      ...current,
                      [section.title]: !current[section.title],
                    }))}
                  >
                    <Ionicons name={SECTION_ICONS[section.title]} size={20} color={COLORS.green} />
                    <Text style={styles.sectionTitle}>{toTitleCase(section.title)}</Text>
                    <Ionicons
                      name={openSections[section.title] ? "chevron-down" : "chevron-forward"}
                      size={15}
                      color={COLORS.green}
                    />
                  </Pressable>
                  {openSections[section.title] ? section.items.map((item) => {
                    const isCurrent = section.title === activeSection && item === activeItem;
                    const itemKey = `${section.title}-${item}`;
                    const isHovered = hoveredItem === itemKey;
                    return (
                      <Pressable
                        key={itemKey}
                        accessibilityRole="button"
                        accessibilityState={{ selected: isCurrent }}
                        onPress={() => {
                          if (section.title === "LIVE DASHBOARD" && item === "Business Scenario") {
                            closeSidebar();
                            if (onDashboardTabChange) onDashboardTabChange("Business Analysis");
                            else { setDashboardTabTarget("Business Analysis"); router.navigate("/(tabs)/dashboard" as any); }
                          } else if (section.title === "LIVE DASHBOARD" && (item === "MTD Sales" || item === "P&L Breakdown" || item === "Inventory Insights")) {
                            closeSidebar();
                            if (onDashboardTabChange) onDashboardTabChange(item);
                            else { setDashboardTabTarget(item); router.navigate("/(tabs)/dashboard" as any); }
                          } else if (section.title === "FINANCIAL METRICS" && item === "Finance Dashboard") {
                            closeSidebar();
                            router.navigate("/(tabs)/pnl" as any);
                          } else if (section.title === "WHAT-IF SIMULATOR" && item === "What-If Simulator") {
                            closeSidebar();
                            router.navigate("/(tabs)/what-if" as any);
                          } else if (section.title === "CUSTOMER REVIEWS" && item === "Customer Reviews") {
                            closeSidebar();
                            router.navigate("/(tabs)/reviews" as any);
                          }
                        }}
                        onHoverIn={() => setHoveredItem(itemKey)}
                        onHoverOut={() => setHoveredItem(null)}
                        style={({ pressed }) => [
                          styles.subItem,
                          isCurrent && styles.subItemSelected,
                          (pressed || isHovered) && styles.subItemPressed,
                        ]}
                      >
                        {({ pressed }) => (
                          <Text style={[
                            styles.subItemText,
                            isCurrent && styles.subItemTextSelected,
                            (pressed || isHovered) && styles.subItemTextPressed,
                          ]}>
                            {item}
                          </Text>
                        )}
                      </Pressable>
                    );
                  }) : null}
                </View>
              ))}
            </ScrollView>
          </Animated.View>
        </View>
      </Modal>
    </>
  );
}

const styles = StyleSheet.create({
  menuButton: {
    width: 38,
    height: 36,
    alignItems: "center",
    justifyContent: "center",
    borderRadius: 9,
    borderWidth: 1,
    borderColor: COLORS.lightGray,
    backgroundColor: COLORS.bgCard,
  },
  overlay: { flex: 1, position: "relative" },
  backdrop: { flex: 1, backgroundColor: "rgba(24, 33, 29, 0.34)" },
  panel: {
    position: "absolute",
    top: 0,
    right: 0,
    bottom: 0,
    width: 280,
    maxWidth: "82%",
    zIndex: 2,
    backgroundColor: COLORS.bgCard,
    paddingTop: 58,
    paddingHorizontal: 18,
    borderTopLeftRadius: 18,
    borderBottomLeftRadius: 18,
    elevation: 18,
    shadowColor: COLORS.black,
    shadowOffset: { width: -4, height: 0 },
    shadowOpacity: 0.16,
    shadowRadius: 18,
  },
  header: {
    flexDirection: "row",
    alignItems: "center",
    justifyContent: "flex-start",
    paddingBottom: 22,
    borderBottomWidth: 1,
    borderBottomColor: COLORS.borderLine,
  },
  brandLogo: { width: 150, height: 33 },
  title: { color: COLORS.darkText, fontSize: 20, fontWeight: "700", marginTop: 9 },
  platformHeading: { flexDirection: "row", alignItems: "center", gap: 8, marginTop: 23, marginBottom: 12, marginLeft: 3 },
  platformLabel: { color: COLORS.green, fontSize: 11, fontWeight: "800", letterSpacing: 1.1 },
  countryDropdownWrap: { position: "relative", zIndex: 30 },
  countryDropdownButton: { minHeight: 43, flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingHorizontal: 11, borderRadius: 7, borderWidth: 1, borderColor: "rgba(65, 64, 66, 0.2)", backgroundColor: COLORS.white },
  countryDropdownLabelGroup: { flexDirection: "row", alignItems: "center", gap: 9 },
  countryDropdownLabel: { color: COLORS.charcoal, fontSize: 13, fontWeight: "600" },
  countryDropdownMenu: { position: "absolute", top: 47, left: 0, right: 0, zIndex: 31, elevation: 12, borderRadius: 7, borderWidth: 1, borderColor: COLORS.lightGray, backgroundColor: COLORS.white, overflow: "hidden" },
  loadingRow: { flexDirection: "row", alignItems: "center", gap: 10, paddingVertical: 14, paddingHorizontal: 10 },
  loadingText: { color: COLORS.mutedText, fontSize: 13 },
  countryOption: { minHeight: 40, flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingHorizontal: 12 },
  countryOptionSelected: { backgroundColor: "#EAF4EF" },
  countryOptionText: { color: COLORS.charcoal, fontSize: 13 },
  countryOptionTextSelected: { color: COLORS.green, fontWeight: "700" },
  menuScroll: { flex: 1, marginTop: 18, borderTopWidth: 1, borderTopColor: COLORS.borderLine, paddingTop: 3 },
  section: { paddingTop: 9, paddingBottom: 3 },
  sectionHeading: { minHeight: 39, flexDirection: "row", alignItems: "center", gap: 10, paddingHorizontal: 8, borderRadius: 7 },
  sectionHeadingPressed: { backgroundColor: "rgba(94, 166, 142, 0.13)" },
  sectionTitle: { flex: 1, color: COLORS.green, fontSize: 12, fontWeight: "700", letterSpacing: 0.25, textTransform: "uppercase" },
  subItem: { minHeight: 34, justifyContent: "center", paddingLeft: 39, paddingRight: 8, borderRadius: 6 },
  subItemSelected: { backgroundColor: "#EAF4EF" },
  subItemPressed: { backgroundColor: "rgba(94, 166, 142, 0.13)" },
  subItemText: { color: COLORS.mutedText, fontSize: 12 },
  subItemTextSelected: { color: COLORS.green, fontWeight: "700" },
  subItemTextPressed: { color: COLORS.green },
});
