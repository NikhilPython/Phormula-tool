import { useEffect, useState } from "react";
import { API_BASE_URL } from "../../constants/config";
import { useAuth, type User } from "./AuthContext";

export function useUserProfile() {
  const { token, user } = useAuth();
  const [profile, setProfile] = useState<User | null>(user);

  useEffect(() => {
    setProfile(user);
  }, [user]);

  useEffect(() => {
    if (!token) return;
    const controller = new AbortController();
    void fetch(`${API_BASE_URL}/get_user_data`, {
      method: "GET",
      headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
      signal: controller.signal,
    })
      .then(async (response) => {
        const result = await response.json().catch(() => null);
        if (response.ok && result && !controller.signal.aborted) {
          setProfile((current) => ({ ...(current ?? {}), ...result }));
        }
      })
      .catch(() => undefined);
    return () => controller.abort();
  }, [token]);

  return profile;
}
