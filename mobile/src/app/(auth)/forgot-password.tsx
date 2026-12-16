import React, { useState } from "react";
import {
  ActivityIndicator,
  Alert,
  KeyboardAvoidingView,
  Platform,
  StyleSheet,
  TouchableOpacity,
  View,
} from "react-native";
import { Link, useLocalSearchParams } from "expo-router";
import { Text, TextInput } from "../../components/typography";
import Heading from "../../components/ui/Heading";
import { API_BASE_URL } from "../../constants/config";
import { COLORS } from "../../constants/colors";

export default function ForgotPasswordScreen() {
  const params = useLocalSearchParams<{ email?: string }>();
  const [email, setEmail] = useState(String(params.email || ""));
  const [otp, setOtp] = useState("");
  const [password, setPassword] = useState("");
  const [confirmPassword, setConfirmPassword] = useState("");
  const [codeSent, setCodeSent] = useState(false);
  const [submitting, setSubmitting] = useState(false);

  const post = async (path: string, body: Record<string, string>) => {
    const response = await fetch(`${API_BASE_URL}${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify(body),
    });
    const result = await response.json().catch(() => ({}));
    if (!response.ok || result?.success === false) {
      throw new Error(result?.message || result?.error || "Please try again.");
    }
    return result;
  };

  const requestCode = async () => {
    if (!email.trim()) {
      Alert.alert("Email required", "Enter your account email address.");
      return;
    }
    try {
      setSubmitting(true);
      const result = await post("/forgot_password", { email: email.trim().toLowerCase() });
      setCodeSent(true);
      Alert.alert("Code sent", result?.message || "Check your email for a password reset code.");
    } catch (error) {
      Alert.alert("Could not send code", error instanceof Error ? error.message : "Please try again.");
    } finally {
      setSubmitting(false);
    }
  };

  const resetPassword = async () => {
    if (!/^\d{6}$/.test(otp)) {
      Alert.alert("Invalid code", "Enter the 6-digit code sent to your email.");
      return;
    }
    if (password.length < 8) {
      Alert.alert("Invalid password", "Your new password must be at least 8 characters.");
      return;
    }
    if (password !== confirmPassword) {
      Alert.alert("Passwords do not match", "Enter the same password in both fields.");
      return;
    }
    try {
      setSubmitting(true);
      const result = await post("/reset-password-otp", {
        email: email.trim().toLowerCase(),
        otp,
        password,
      });
      Alert.alert("Password updated", result?.message || "You can now sign in with your new password.");
      setOtp("");
      setPassword("");
      setConfirmPassword("");
      setCodeSent(false);
    } catch (error) {
      Alert.alert("Could not reset password", error instanceof Error ? error.message : "Please try again.");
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
        <Heading variant="auth" style={styles.heading}>Forgot password?</Heading>
        <Text style={styles.subtitle}>
          {codeSent ? "Enter the code from your email and choose a new password." : "We’ll send a reset code to your account email."}
        </Text>

        <Text style={styles.label}>Email Address</Text>
        <TextInput
          style={styles.input}
          placeholder="Enter your email"
          placeholderTextColor="#999"
          value={email}
          onChangeText={setEmail}
          keyboardType="email-address"
          autoCapitalize="none"
          autoCorrect={false}
          editable={!codeSent}
        />

        {codeSent ? <>
          <Text style={styles.label}>Verification Code</Text>
          <TextInput
            style={styles.input}
            placeholder="6-digit code"
            placeholderTextColor="#999"
            value={otp}
            onChangeText={(value) => setOtp(value.replace(/\D/g, "").slice(0, 6))}
            keyboardType="number-pad"
            maxLength={6}
          />
          <Text style={styles.label}>New Password</Text>
          <TextInput
            style={styles.input}
            placeholder="At least 8 characters"
            placeholderTextColor="#999"
            value={password}
            onChangeText={setPassword}
            secureTextEntry
          />
          <Text style={styles.label}>Confirm New Password</Text>
          <TextInput
            style={styles.input}
            placeholder="Re-enter your new password"
            placeholderTextColor="#999"
            value={confirmPassword}
            onChangeText={setConfirmPassword}
            secureTextEntry
          />
        </> : null}

        <TouchableOpacity
          style={[styles.button, submitting && styles.buttonDisabled]}
          onPress={codeSent ? resetPassword : requestCode}
          disabled={submitting}
        >
          {submitting ? <ActivityIndicator color="#FFFFFF" /> : (
            <Text style={styles.buttonText}>{codeSent ? "Reset Password" : "Send Reset Code"}</Text>
          )}
        </TouchableOpacity>

        <View style={styles.footer}>
          <Text style={styles.footerText}>Remember your password? </Text>
          <Link href="/(auth)/signin" style={styles.link}>Sign In</Link>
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
    width: "100%",
    maxWidth: 440,
    alignSelf: "center",
  },
  heading: {
    color: COLORS.green,
  },
  subtitle: {
    color: "#7B8580",
    fontSize: 14,
    marginTop: 8,
    marginBottom: 28,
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
    marginTop: 26,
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
