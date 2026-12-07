import React from "react";
import { View, StyleSheet } from "react-native";
import { Text } from "../../components/typography";

export default function InventoryScreen() {
  return (
    <View style={styles.container}>
      <Text style={styles.heading}>Inventory</Text>
      <Text style={styles.subtitle}>
        Your inventory overview will appear here.
      </Text>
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
  heading: {
    fontSize: 28,
    fontWeight: "700",
    color: "#25332E",
  },
  subtitle: {
    color: "#7B8580",
    marginTop: 10,
  },
});
