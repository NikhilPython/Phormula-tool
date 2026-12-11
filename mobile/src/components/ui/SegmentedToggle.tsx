import React from "react";
import { StyleSheet, TouchableOpacity, View } from "react-native";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";

export type SegmentedOption<T extends string | number = string> = {
  value: T;
  label: string;
  disabled?: boolean;
};

type SegmentedToggleProps<T extends string | number> = {
  value: T;
  options: SegmentedOption<T>[];
  onChange: (value: T) => void;
  disabled?: boolean;
  compact?: boolean;
};

/** Mobile equivalent of the web app's compact SegmentedToggle. */
export default function SegmentedToggle<T extends string | number>({
  value,
  options,
  onChange,
  disabled = false,
  compact = false,
}: SegmentedToggleProps<T>) {
  return (
    <View style={styles.container}>
      {options.map((option) => {
        const selected = option.value === value;
        return (
          <TouchableOpacity
            key={String(option.value)}
            accessibilityRole="button"
            accessibilityState={{ selected, disabled: disabled || option.disabled }}
            disabled={disabled || option.disabled}
            onPress={() => onChange(option.value)}
            style={[styles.option, compact && styles.optionCompact, selected && styles.optionSelected, (disabled || option.disabled) && styles.disabled]}
          >
            <Text style={[styles.label, compact && styles.labelCompact, selected && styles.labelSelected]} numberOfLines={1}>
              {option.label}
            </Text>
          </TouchableOpacity>
        );
      })}
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    flexDirection: "row",
    alignItems: "center",
    alignSelf: "flex-start",
    gap: 3,
    padding: 3,
    borderWidth: 1,
    borderColor: "#C4C4C4",
    borderRadius: 9,
    backgroundColor: "#F9FAFB",
  },
  option: { minHeight: 27, justifyContent: "center", paddingHorizontal: 10, borderRadius: 6 },
  optionCompact: { minHeight: 25, paddingHorizontal: 7 },
  optionSelected: { backgroundColor: COLORS.green, elevation: 1 },
  disabled: { opacity: 0.55 },
  label: { color: COLORS.charcoal, fontSize: 10, fontWeight: "500" },
  labelCompact: { fontSize: 9 },
  labelSelected: { color: COLORS.white, fontWeight: "700" },
});
