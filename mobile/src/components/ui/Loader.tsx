import React from "react";
import { StyleSheet, View, type StyleProp, type ViewStyle } from "react-native";
import { Image } from "expo-image";

const loaderImage = require("../../../assets/images/infinityNew.gif");

type LoaderProps = {
  size?: number;
  label?: string;
  transparent?: boolean;
  fullscreen?: boolean;
  style?: StyleProp<ViewStyle>;
};

/** Mobile version of the web Loader, using its public infinityNew.gif asset. */
export default function Loader({
  size = 80,
  label = "Loading…",
  transparent = true,
  fullscreen = false,
  style,
}: LoaderProps) {
  return (
    <View
      accessible
      accessibilityRole="progressbar"
      accessibilityLabel={label}
      style={[
        fullscreen ? styles.fullscreen : styles.inline,
        !transparent && styles.opaque,
        !fullscreen && { width: size, height: size, minWidth: size, minHeight: size },
        style,
      ]}
    >
      <Image
        source={loaderImage}
        accessible={false}
        contentFit="contain"
        style={{ width: size * 0.82, height: size * 0.82 }}
      />
    </View>
  );
}

const styles = StyleSheet.create({
  inline: { alignItems: "center", justifyContent: "center" },
  fullscreen: { ...StyleSheet.absoluteFillObject, zIndex: 9999, alignItems: "center", justifyContent: "center" },
  opaque: { backgroundColor: "#F7F9F8" },
});
