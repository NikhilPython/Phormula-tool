import React, { useState } from "react";
import {
  View,
  TouchableOpacity,
  StyleSheet,
  KeyboardAvoidingView,
  Platform,
  Alert,
  ActivityIndicator,
  Image,
} from "react-native";
import { Text, TextInput } from "../../components/typography";
import { Ionicons } from "@expo/vector-icons";
import Heading from "../../components/ui/Heading";
import { Link, useRouter } from "expo-router";
import { useAuth } from "../../services/auth/AuthContext";
import { COLORS } from "@/constants/colors";

export default function SignInScreen() {
  const router = useRouter();
  const { signIn } = useAuth();

  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [showPassword, setShowPassword] = useState(false);
  const [keepLoggedIn, setKeepLoggedIn] = useState(true);
  const [submitting, setSubmitting] = useState(false);
  const isSignInDisabled = !email.trim() || !password || submitting;

  const handleSignIn = async () => {
    if (!email.trim() || !password) {
      Alert.alert("Missing details", "Please enter your email and password.");
      return;
    }

    try {
      setSubmitting(true);
      await signIn(email.trim(), password, keepLoggedIn);
      router.replace("/(tabs)/dashboard");
    } catch (error) {
      Alert.alert(
        "Sign In Failed",
        error instanceof Error ? error.message : "Unable to sign in."
      );
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <KeyboardAvoidingView
      style={styles.container}
      behavior={Platform.OS === "ios" ? "padding" : undefined}
    >
      <View style={styles.content}>
        <View style={styles.logoContainer}>
        <Image
          source={require("../../../assets/images/phormula-logo.png")}
          style={styles.brandLogo}
          resizeMode="contain"
          accessibilityLabel="Phormula logo"
        />
        </View>
        <View style={styles.formContent}>
        <Heading variant="auth" style={styles.heading}>
          Welcome!
        </Heading>
        <Text style={styles.subtitle}>
          Sign in to continue to your business dashboard.
        </Text>

        <Text style={styles.label}>Email</Text>
        <TextInput
          style={styles.input}
          placeholder="Enter your email"
          placeholderTextColor="#999"
          value={email}
          onChangeText={setEmail}
          keyboardType="email-address"
          autoCapitalize="none"
          autoCorrect={false}
        />

        <Text style={styles.label}>Password</Text>
        <View style={styles.passwordInputContainer}>
          <TextInput
            style={[styles.input, styles.passwordInput]}
            placeholder="Enter your password"
            placeholderTextColor="#999"
            value={password}
            onChangeText={setPassword}
            secureTextEntry={!showPassword}
          />
          <TouchableOpacity
            accessibilityRole="button"
            accessibilityLabel={showPassword ? "Hide password" : "Show password"}
            onPress={() => setShowPassword((visible) => !visible)}
            style={styles.passwordVisibilityButton}
          >
            <Ionicons
              name={showPassword ? "eye-off-outline" : "eye-outline"}
              size={20}
              color="#7B8580"
            />
          </TouchableOpacity>
        </View>

        <View style={styles.optionsRow}>
          <TouchableOpacity
            accessibilityRole="checkbox"
            accessibilityState={{ checked: keepLoggedIn }}
            onPress={() => setKeepLoggedIn((checked) => !checked)}
            style={styles.rememberOption}
          >
            <Ionicons
              name={keepLoggedIn ? "checkbox" : "square-outline"}
              size={19}
              color={keepLoggedIn ? COLORS.darkBlue : "#7B8580"}
            />
            <Text style={styles.rememberText}>Keep me logged in</Text>
          </TouchableOpacity>
          <TouchableOpacity
            accessibilityRole="link"
            onPress={() => router.push({
              pathname: "/(auth)/forgot-password",
              params: { email: email.trim() },
            })}
          >
            <Text style={styles.forgotLink}>Forgot password?</Text>
          </TouchableOpacity>
        </View>

        <TouchableOpacity
          style={[styles.button, isSignInDisabled && styles.buttonDisabled]}
          onPress={handleSignIn}
          disabled={isSignInDisabled}
        >
          {submitting ? (
            <ActivityIndicator color="#FFFFFF" />
          ) : (
            <Text style={styles.buttonText}>Sign In</Text>
          )}
        </TouchableOpacity>
        </View>

        <View style={styles.footer}>
          <Text style={styles.footerText}>Don't have an account? </Text>
          <Link href="/(auth)/signup" style={styles.link}>
            Sign Up
          </Link>
        </View>
      </View>
    </KeyboardAvoidingView>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: "#F7F9F8",
    justifyContent: "center",
    padding: 24,
  },
  content: {
    position: "relative",
    flex: 1,
    width: "100%",
    maxWidth: 440,
    alignSelf: "center",
    justifyContent: "space-between",
  },
  logoContainer: {
    position: "absolute",
    top: 100,
    left: 0,
    right: 0,
    alignItems: "center",
  },
  formContent: {
    flex: 1,
    justifyContent: "center",
  },
  brandLogo: {
    width: 190,
    height: 42,
  },
  heading: {
    color: COLORS.green,
    fontWeight: "500",
  },
  subtitle: {
    color: "#7B8580",
    fontSize: 14,
    marginTop: 8,
    marginBottom: 32,
    lineHeight: 21,
  },
  label: {
    color: COLORS.darkText,
    fontSize: 13,
    fontWeight: "600",
    marginBottom: 8,
  },
  input: {
    height: 52,
    borderWidth: 1,
    borderColor: "#DDE5E0",
    borderRadius: 10,
    paddingHorizontal: 14,
    backgroundColor: "#FFFFFF",
    color: "#26352E",
    marginBottom: 20,
    fontSize: 14,
  },
  passwordInputContainer: {
    position: "relative",
  },
  passwordInput: {
    paddingRight: 48,
  },
  passwordVisibilityButton: {
    position: "absolute",
    right: 14,
    top: 0,
    height: 52,
    width: 28,
    alignItems: "center",
    justifyContent: "center",
  },
  optionsRow: {
    flexDirection: "row",
    alignItems: "center",
    justifyContent: "space-between",
    marginTop: -8,
    marginBottom: 16,
  },
  rememberOption: {
    flexDirection: "row",
    alignItems: "center",
    gap: 7,
    minHeight: 36,
  },
  rememberText: {
    color: COLORS.darkText,
    fontSize: 12,
  },
  forgotLink: {
    color: COLORS.darkBlue,
    fontSize: 12,
  },
  button: {
    height: 52,
    backgroundColor: COLORS.darkBlue,
    borderRadius: 10,
    alignItems: "center",
    justifyContent: "center",
    marginTop: 8,
  },
  buttonDisabled: {
    opacity: 0.7,
  },
  buttonText: {
    color: COLORS.lightYellow,
    fontSize: 15,
    fontWeight: "700",
  },
  footer: {
    flexDirection: "row",
    justifyContent: "center",
    paddingBottom: 12,
  },
  footerText: {
    color: "#7B8580",
    fontSize: 14,
  },
  link: {
    color: "#5EA68E",
    fontWeight: "700",
    fontSize: 14,
  },
});
