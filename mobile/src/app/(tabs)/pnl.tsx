import React from "react";
import { View, StyleSheet } from "react-native";
import { Text } from "../../components/typography";
import Heading from "../../components/ui/Heading";
import PreviewModeOverlay from "../../components/ui/PreviewModeOverlay";
import { useMarketplacePreview } from "../../hooks/useMarketplacePreview";

export default function PnlScreen() {
  const previewMode = useMarketplacePreview();
  return (
    <View style={styles.container}>
      <Heading variant="screen">P&L Overview</Heading>
      <Text style={styles.subtitle}>
        Your financial analytics will appear here.
      </Text>
      <PreviewModeOverlay visible={previewMode} />
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: "#F7F9F8",
    padding: 24,
    paddingTop: 55,
  },
  subtitle: {
    color: "#7B8580",
    marginTop: 10,
  },
});
