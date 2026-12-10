import React from "react";
import { View, StyleSheet } from "react-native";
import { Text } from "../../components/typography";
import Heading from "../../components/ui/Heading";

export default function InventoryScreen() {
  return (
    <View style={styles.container}>
      <Heading variant="screen">Inventory</Heading>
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
  subtitle: {
    color: "#7B8580",
    marginTop: 10,
  },
});
