import { Redirect } from "expo-router";
import { useAuth } from "../services/auth/AuthContext";
import Loader from "../components/ui/Loader";

export default function Index() {
  const { token, loading } = useAuth();

  if (loading) {
    return <Loader fullscreen label="Loading your session…" />;
  }

  return token ? (
    <Redirect href="/(tabs)/dashboard" />
  ) : (
    <Redirect href="/(auth)/signin" />
  );
}
