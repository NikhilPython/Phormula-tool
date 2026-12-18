import React from "react";
import { View, StyleSheet } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import OverviewPageHeader from "../../components/navigation/OverviewPageHeader";
import PreviewModeOverlay from "../../components/ui/PreviewModeOverlay";
import { useMarketplacePreview } from "../../hooks/useMarketplacePreview";

export default function PnlScreen() {
  const previewMode = useMarketplacePreview();
  const insets = useSafeAreaInsets();
  return (
    <View style={[styles.container, { paddingTop: insets.top + 2 }]}>
      <OverviewPageHeader title="Financial Metrics" subtitle="Track your profitability and key metrics" activeItem="Finance Dashboard" activeSection="FINANCIAL METRICS" previewMode={previewMode} />
      <PreviewModeOverlay visible={previewMode} />
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: "#F7F9F8",
    paddingHorizontal: 16,
  },
});
