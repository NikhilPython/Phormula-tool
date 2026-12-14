import { useEffect, useState } from "react";
import { Stack } from "expo-router";
import { useFonts } from "expo-font";
import {
  Lato_300Light,
  Lato_400Regular,
  Lato_700Bold,
  Lato_900Black,
} from "@expo-google-fonts/lato";
import * as SplashScreen from "expo-splash-screen";
import { Modal } from "react-native";
import "../global.css";
import { AuthProvider, useAuth } from "../services/auth/AuthContext";
import StartupSplash from "../components/ui/StartupSplash";

void SplashScreen.preventAutoHideAsync();

function AppShell({ fontsReady }: { fontsReady: boolean }) {
  const { loading: authLoading } = useAuth();
  const [nativeSplashHidden, setNativeSplashHidden] = useState(false);
  const [minimumDurationElapsed, setMinimumDurationElapsed] = useState(false);

  useEffect(() => {
    void SplashScreen.hideAsync()
      .catch(() => undefined)
      .finally(() => setNativeSplashHidden(true));
    const timer = setTimeout(() => setMinimumDurationElapsed(true), 900);
    return () => clearTimeout(timer);
  }, []);

  const showSplash = !nativeSplashHidden || !fontsReady || authLoading || !minimumDurationElapsed;

  return (
    <>
      <Stack screenOptions={{ headerShown: false }}>
        <Stack.Screen name="index" />
        <Stack.Screen name="(auth)" />
        <Stack.Screen name="(tabs)" />
        <Stack.Screen name="account-settings" />
        <Stack.Screen name="team-members" />
        <Stack.Screen name="business-overview" />
      </Stack>
      <Modal
        visible={showSplash}
        animationType="fade"
        presentationStyle="fullScreen"
        statusBarTranslucent
        onRequestClose={() => undefined}
      >
        <StartupSplash />
      </Modal>
    </>
  );
}

export default function RootLayout() {
  const [fontsLoaded, fontError] = useFonts([
    {
      fontFamily: "Lato",
      fontDefinitions: [
        { path: Lato_300Light, weight: 300 },
        { path: Lato_400Regular, weight: 400 },
        { path: Lato_700Bold, weight: 700 },
        { path: Lato_900Black, weight: 900 },
      ],
    },
  ]);

  return (
    <AuthProvider>
      <AppShell fontsReady={fontsLoaded || Boolean(fontError)} />
    </AuthProvider>
  );
}
