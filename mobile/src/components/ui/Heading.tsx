import React from "react";
import type { TextProps } from "react-native";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";

export type HeadingVariant = "dashboard" | "section" | "screen" | "auth" | "title" | "compact";

type HeadingProps = TextProps & {
  variant?: HeadingVariant;
};

const variantStyles = {
  dashboard: { color: COLORS.darkText, fontSize: 19, lineHeight: 25, fontWeight: "700" as const, marginTop: 3 },
  section: { color: COLORS.darkText, fontSize: 17, lineHeight: 22, fontWeight: "700" as const },
  screen: { color: COLORS.darkText, fontSize: 28, lineHeight: 34, fontWeight: "700" as const },
  auth: { color: COLORS.darkText, fontSize: 29, lineHeight: 35, fontWeight: "700" as const },
  title: { color: COLORS.darkText, fontSize: 24, lineHeight: 30, fontWeight: "700" as const },
  compact: { color: COLORS.darkText, fontSize: 15, lineHeight: 20, fontWeight: "700" as const },
};

/** Reusable Lato heading styles used across mobile screens and sections. */
export default function Heading({ variant = "section", style, accessibilityRole = "header", ...props }: HeadingProps) {
  return <Text accessibilityRole={accessibilityRole} style={[variantStyles[variant], style]} {...props} />;
}
