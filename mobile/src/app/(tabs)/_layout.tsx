import React, { useEffect, useRef } from "react";
import { Tabs, Redirect, useRouter } from "expo-router";
import { useAuth } from "../../services/auth/AuthContext";
import { Animated, View, StyleSheet, TouchableOpacity } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { Ionicons, MaterialIcons } from "@expo/vector-icons";
import { COLORS } from "../../constants/colors";
import { SidebarDrawerProvider, useSidebarDrawer } from "../../components/navigation/SidebarDrawerContext";
import ViewportLoader from "../../components/ui/ViewportLoader";
import { BottomTabBarVisibilityProvider, useBottomTabBarVisibility } from "../../components/navigation/BottomTabBarVisibilityContext";

import {
  WalletIcon,
  AnalyticsIcon,
  PieChartIcon,
  GridIcon,
} from "../../components/icons/Icons";

// Ionicons Map
const IONICONS: Record<string, keyof typeof Ionicons.glyphMap> = {
  pnl: "trending-up",
  "what-if": "flask-outline",
  reviews: "star-outline",
  account: "person-outline",
};

// 2. Material Icons Map (Added your requested icon here)
const MATERIAL_ICONS: Record<string, keyof typeof MaterialIcons.glyphMap> = {
  inventory: "inventory",
  // You can add more Material icons here
};

// Custom SVG Icons Map
const ICON_COMPONENTS: Record<string, React.ComponentType<{ color?: string; size?: number }>> = {
  dashboard: GridIcon, // Note: changed this to WalletIcon to match your image, change back to GridIcon if you prefer
  // pnl: AnalyticsIcon,
  // inventory: PieChartIcon,
  // account is handled by EXPO_ICONS
};

function CustomTabBar({ state }: any) {
  const insets = useSafeAreaInsets();
  const router = useRouter();
  const { selectedCountry } = useSidebarDrawer();
  const { visible, setVisible } = useBottomTabBarVisibility();
  const translateY = useRef(new Animated.Value(0)).current;
  const visibleRoutes = state.routes.filter((route: any) => !(route.name === "reviews" && selectedCountry.toLowerCase() === "global"));
  const isAccountScreen = state.routes[state.index]?.name === "account";

  useEffect(() => {
    Animated.spring(translateY, { toValue: visible ? 0 : 100, useNativeDriver: true, speed: 20, bounciness: 0 }).start();
  }, [translateY, visible]);
  useEffect(() => { setVisible(true); }, [setVisible, state.index]);
  useEffect(() => {
    if (selectedCountry.toLowerCase() === "global" && state.routes[state.index]?.name === "reviews") {
      router.navigate("/(tabs)/dashboard" as any);
    }
  }, [router, selectedCountry, state.index, state.routes]);

  if (isAccountScreen) return null;

  return (
    <Animated.View
      pointerEvents="box-none"
      style={[styles.wrapper, { bottom: Math.max(insets.bottom, 16), opacity: translateY.interpolate({ inputRange: [0, 100], outputRange: [1, 0] }), transform: [{ translateY }] }]}
    >
      <View style={styles.tabBarContainer}>
        {visibleRoutes.map((route: any) => {
          const isFocused = state.routes[state.index]?.key === route.key;

          const onPress = () => {
            if (!isFocused) {
              router.navigate(`/(tabs)/${route.name}` as any);
            }
          };

          // 1. Grab the icon definitions
          const SvgIcon = ICON_COMPONENTS[route.name];
          const IoniconsName = IONICONS[route.name];
          const MaterialIconName = MATERIAL_ICONS[route.name];

          // 2. Shared styling props
          const iconColor = isFocused ? COLORS.lightYellow : COLORS.charcoal;
          const iconSize = 20;

          // 3. Determine which icon to render
          let renderIcon;
          if (SvgIcon) {
            renderIcon = <SvgIcon size={iconSize} color={iconColor} />;
          } else if (IoniconsName) {
            renderIcon = <Ionicons name={IoniconsName} size={iconSize} color={iconColor} />;
          } else if (MaterialIconName) {
            renderIcon = <MaterialIcons name={MaterialIconName} size={iconSize} color={iconColor} />;
          } else {
            renderIcon = <GridIcon size={iconSize} color={iconColor} />; // Fallback
          }

          return (
            <TouchableOpacity
              key={route.key}
              accessibilityRole="button"
              accessibilityLabel={route.name}
              accessibilityState={isFocused ? { selected: true } : {}}
              onPress={onPress}
              activeOpacity={0.7}
              style={[styles.iconContainer, isFocused && styles.iconContainerActive]}
            >
              {/* 4. Render the dynamic icon */}
              {renderIcon}
            </TouchableOpacity>
          );
        })}
      </View>
    </Animated.View>
  );
}

export default function TabsLayout() {
  const { token, loading } = useAuth();

  if (loading) {
    return <ViewportLoader label="Loading your dashboard…" />;
  }

  if (!token) {
    return <Redirect href="/(auth)/signin" />;
  }

  return (
    <SidebarDrawerProvider>
      <BottomTabBarVisibilityProvider>
      <Tabs
        tabBar={(props) => <CustomTabBar {...props} />}
        screenOptions={{
          headerShown: false,
          tabBarShowLabel: false,
        }}
      >
        <Tabs.Screen name="dashboard" options={{ title: "Dashboard" }} />
        <Tabs.Screen name="pnl" options={{ title: "P&L" }} />
        <Tabs.Screen name="what-if" options={{ title: "What-If Simulator" }} />
        <Tabs.Screen name="reviews" options={{ title: "Customer Reviews" }} />
        <Tabs.Screen name="account" options={{ title: "Account" }} />
      </Tabs>
      </BottomTabBarVisibilityProvider>
    </SidebarDrawerProvider>
  );
}

const styles = StyleSheet.create({
  wrapper: {
    position: "absolute",
    left: 0,
    right: 0,
    alignItems: "center",
  },
  tabBarContainer: {
    flexDirection: "row",
    alignItems: "center",
    gap: 6,
    padding: 6,
    borderRadius: 999,
    borderWidth: StyleSheet.hairlineWidth,
    backgroundColor: COLORS.bgPill,
    borderColor: COLORS.border,
    shadowColor: COLORS.shadow,
    shadowOffset: { width: 0, height: 6 },
    shadowOpacity: 0.1,
    shadowRadius: 14,
    elevation: 8,
  },
  iconContainer: {
    width: 44,
    height: 44,
    borderRadius: 22,
    justifyContent: "center",
    alignItems: "center",
  },
  iconContainerActive: {
    backgroundColor: COLORS.green,
  },
});
