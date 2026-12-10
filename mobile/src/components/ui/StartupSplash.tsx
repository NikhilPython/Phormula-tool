import React from "react";
import { Image, StyleSheet, View } from "react-native";
import { Text } from "../typography";

const brandLogo = require("../../../assets/images/phormula-logo.png");

export default function StartupSplash() {
  return (
    <View style={styles.container}>
      <View style={styles.brand}>
        <Image source={brandLogo} resizeMode="contain" style={styles.logo} accessibilityLabel="Phormula" />
        <Text style={styles.caption}>Getting your workspace ready</Text>
      </View>
      <View style={styles.progressMark} />
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    ...StyleSheet.absoluteFillObject,
    zIndex: 9999,
    alignItems: "center",
    justifyContent: "center",
    gap: 28,
    backgroundColor: "#F7F9F8",
  },
  brand: { alignItems: "center", gap: 12 },
  logo: { width: 265, height: 58 },
  caption: { color: "#7B8580", fontSize: 13 },
  progressMark: { width: 34, height: 3, borderRadius: 2, backgroundColor: "#5AA88F" },
});
