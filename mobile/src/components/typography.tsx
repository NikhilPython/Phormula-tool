import React from "react";
import {
  Text as NativeText,
  TextInput as NativeTextInput,
  type TextInstance,
  type TextInputInstance,
  type TextInputProps,
  type TextProps,
} from "react-native";

export const Text = React.forwardRef<TextInstance, TextProps>(function AppText(
  { style, ...props },
  ref,
) {
  return (
    <NativeText
      ref={ref}
      style={[style, { fontFamily: "Lato" }]}
      {...props}
    />
  );
});

export const TextInput = React.forwardRef<TextInputInstance, TextInputProps>(
  function AppTextInput({ style, ...props }, ref) {
    return (
      <NativeTextInput
        ref={ref}
        style={[style, { fontFamily: "Lato" }]}
        {...props}
      />
    );
  },
);
