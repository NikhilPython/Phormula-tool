import { Redirect } from "expo-router";
import { useAuth } from "../services/auth/AuthContext";
import ViewportLoader from "../components/ui/ViewportLoader";

export default function Index() {
  const { token, loading } = useAuth();

  if (loading) {
    return <ViewportLoader label="Loading your session…" />;
  }

  return token ? (
    <Redirect href="/(tabs)/dashboard" />
  ) : (
    <Redirect href="/(auth)/signin" />
  );
}
