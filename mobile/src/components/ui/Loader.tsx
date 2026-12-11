import React, { useState } from "react";
import { ActivityIndicator, StyleSheet, View, type StyleProp, type ViewStyle } from "react-native";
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
  size = 120,
  label = "Loading…",
  transparent = true,
  fullscreen = false,
  style,
}: LoaderProps) {
  const [imageReady, setImageReady] = useState(false);
  const [imageFailed, setImageFailed] = useState(false);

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
      {!imageReady || imageFailed ? (
        <ActivityIndicator
          color="#5AA88F"
          size={Math.max(24, Math.round(size * 0.45))}
          style={StyleSheet.absoluteFillObject}
          accessible={false}
        />
      ) : null}
      {!imageFailed ? (
        <Image
          source={loaderImage}
          accessible={false}
          contentFit="contain"
          autoplay
          onLoad={() => setImageReady(true)}
          onError={() => setImageFailed(true)}
          style={{ width: size * 0.82, height: size * 0.82 }}
        />
      ) : null}
    </View>
  );
}

const styles = StyleSheet.create({
  inline: { alignItems: "center", justifyContent: "center" },
  fullscreen: { ...StyleSheet.absoluteFillObject, zIndex: 9999, alignItems: "center", justifyContent: "center" },
  opaque: { backgroundColor: "#F7F9F8" },
});
