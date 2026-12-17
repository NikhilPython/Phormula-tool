import React, {
  createContext,
  useContext,
  useEffect,
  useState,
} from "react";
import * as authStorage from "./authStorage";
import { API_BASE_URL } from "../../constants/config";

export type User = {
  user_id?: number | string;
  is_member?: boolean;
  owner_user_id?: number | string;
  member_id?: number | string;
  email?: string;
  name?: string;
  brand_name?: string;
  company_name?: string;
  member_name?: string;
  role?: string;
  modules?: string[];
  marketplaces?: string[];
  countries?: string[];
  country_access?: Record<string, string[]>;
};

type AuthContextType = {
  token: string | null;
  user: User | null;
  loading: boolean;
  signIn: (email: string, password: string, keepLoggedIn?: boolean) => Promise<void>;
  signOut: () => Promise<void>;
};

const AuthContext = createContext<AuthContextType | undefined>(undefined);

const TOKEN_KEY = "phormula_auth_token";
const USER_KEY = "phormula_auth_user";

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [token, setToken] = useState<string | null>(null);
  const [user, setUser] = useState<User | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    const restoreSession = async () => {
      try {
        const savedToken = await authStorage.getItemAsync(TOKEN_KEY);
        const savedUser = await authStorage.getItemAsync(USER_KEY);

        if (savedToken) setToken(savedToken);
        if (savedUser) setUser(JSON.parse(savedUser));
      } catch (error) {
        console.error("Unable to restore login session:", error);
      } finally {
        setLoading(false);
      }
    };

    restoreSession();
  }, []);

  const signIn = async (email: string, password: string, keepLoggedIn = true) => {
    const credentials = JSON.stringify({ email: email.trim().toLowerCase(), password });
    const requestLogin = async (path: string) => {
      const response = await fetch(`${API_BASE_URL}${path}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: credentials,
      });
      const data = await response.json().catch(() => null);
      return { response, data };
    };

    let { response, data } = await requestLogin("/login");
    if (!response.ok || !data?.token) {
      ({ response, data } = await requestLogin("/member_login"));
    }

    if (!response.ok || !data?.token) {
      throw new Error(data?.message || data?.error || "Invalid login credentials.");
    }

    if (keepLoggedIn) {
      await authStorage.setItemAsync(TOKEN_KEY, data.token);
      await authStorage.setItemAsync(USER_KEY, JSON.stringify(data));
    } else {
      await authStorage.deleteItemAsync(TOKEN_KEY);
      await authStorage.deleteItemAsync(USER_KEY);
    }

    setToken(data.token);
    setUser(data);
  };

  const signOut = async () => {
    await authStorage.deleteItemAsync(TOKEN_KEY);
    await authStorage.deleteItemAsync(USER_KEY);
    setToken(null);
    setUser(null);
  };

  return (
    <AuthContext.Provider value={{ token, user, loading, signIn, signOut }}>
      {children}
    </AuthContext.Provider>
  );
}

export function useAuth() {
  const context = useContext(AuthContext);

  if (!context) {
    throw new Error("useAuth must be used inside AuthProvider");
  }

  return context;
}
