import React, { createContext, useContext, useMemo, useState } from "react";

type BottomTabBarVisibility = {
  visible: boolean;
  setVisible: (visible: boolean) => void;
};

const BottomTabBarVisibilityContext = createContext<BottomTabBarVisibility | null>(null);

export function BottomTabBarVisibilityProvider({ children }: { children: React.ReactNode }) {
  const [visible, setVisible] = useState(true);
  const value = useMemo(() => ({ visible, setVisible }), [visible]);
  return <BottomTabBarVisibilityContext.Provider value={value}>{children}</BottomTabBarVisibilityContext.Provider>;
}

export function useBottomTabBarVisibility() {
  const context = useContext(BottomTabBarVisibilityContext);
  if (!context) throw new Error("useBottomTabBarVisibility must be used inside BottomTabBarVisibilityProvider");
  return context;
}
