import React, { useEffect, useRef, useState } from "react";
import { StyleSheet, View, useWindowDimensions, type ViewInstance } from "react-native";
import Loader from "./Loader";

type Props = { label: string; size?: number };

/** Keeps a normal-flow loader centered vertically within the phone viewport. */
export default function ViewportLoader({ label, size = 120 }: Props) {
  const { height: viewportHeight } = useWindowDimensions();
  const containerRef = useRef<ViewInstance | null>(null);
  const [containerTop, setContainerTop] = useState(0);

  useEffect(() => {
    const frame = requestAnimationFrame(() => {
      containerRef.current?.measureInWindow((_x, top) => setContainerTop(top));
    });
    return () => cancelAnimationFrame(frame);
  }, [viewportHeight]);

  return (
    <View
      ref={containerRef}
      style={[styles.container, { height: Math.max(size, viewportHeight - containerTop * 2) }]}
    >
      <Loader size={size} label={label} />
    </View>
  );
}

const styles = StyleSheet.create({
  container: { alignItems: "center", justifyContent: "center" },
});
