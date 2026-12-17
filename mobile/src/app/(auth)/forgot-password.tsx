import React, { useRef, useState } from "react";
import {
  ActivityIndicator,
  Alert,
  KeyboardAvoidingView,
  Platform,
  Image,
  StyleSheet,
  TouchableOpacity,
  TextInput as NativeTextInput,
  View,
} from "react-native";
import { useLocalSearchParams, useRouter } from "expo-router";
import { Ionicons } from "@expo/vector-icons";
import { Text, TextInput } from "../../components/typography";
import Heading from "../../components/ui/Heading";
import { API_BASE_URL } from "../../constants/config";
import { COLORS } from "../../constants/colors";

export default function ForgotPasswordScreen() {
  const router = useRouter();
  const params = useLocalSearchParams<{ email?: string; codeSent?: string; from?: string }>();
  const fromAccountSettings = params.from === "account-settings";
  const [email, setEmail] = useState(String(params.email || ""));
  const [otp, setOtp] = useState("");
  const [password, setPassword] = useState("");
  const [confirmPassword, setConfirmPassword] = useState("");
  const [showPassword, setShowPassword] = useState(false);
  const [showConfirmPassword, setShowConfirmPassword] = useState(false);
  const [codeSent, setCodeSent] = useState(params.codeSent === "1");
  const [submitting, setSubmitting] = useState(false);
  const otpInputs = useRef<Array<React.ElementRef<typeof NativeTextInput> | null>>([]);

  const updateOtpDigit = (value: string, index: number) => {
    const digits = value.replace(/\D/g, "");
    if (!digits) {
      setOtp((current) => {
        const next = current.padEnd(6, " ").split("");
        next[index] = " ";
        return next.join("").trimEnd();
      });
      return;
    }

    if (digits.length > 1) {
      const pastedCode = digits.slice(0, 6);
      setOtp(pastedCode);
      otpInputs.current[Math.min(pastedCode.length, 5)]?.focus();
      return;
    }

    setOtp((current) => {
      const next = current.padEnd(6, " ").split("");
      next[index] = digits;
      return next.join("").trimEnd();
    });
    if (index < 5) otpInputs.current[index + 1]?.focus();
  };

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
      await post("/forgot_password", { email: email.trim().toLowerCase() });
      setCodeSent(true);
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
      Alert.alert(
        "Password updated",
        result?.message || "You can now sign in with your new password.",
        [{ text: fromAccountSettings ? "Back to Account Settings" : "Go to Sign In", onPress: () => fromAccountSettings ? router.back() : router.replace("/(auth)/signin") }],
      );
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
        <Image
          source={require("../../../assets/images/phormula-logo.png")}
          style={styles.brandLogo}
          resizeMode="contain"
          accessibilityLabel="Phormula logo"
        />
        <Heading variant="auth" style={styles.heading}>
          {codeSent ? "Reset your password" : "Forgot password?"}
        </Heading>
        {codeSent ? (
          <>
            <Text style={styles.codeSubtitle}>Enter the verification code sent to your email</Text>
            {/* <View style={styles.emailBadge}>
              <Text style={styles.emailBadgeText}>{email.trim().toLowerCase()}</Text>
            </View> */}
          </>
        ) : (
          <Text style={styles.subtitle}>We’ll send a reset code to your account email.</Text>
        )}

        {!codeSent ? <>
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
        </> : null}

        {codeSent ? <>
          <Text style={styles.label}>Verification Code</Text>
          <View style={styles.otpRow}>
            {Array.from({ length: 6 }, (_, index) => (
              <NativeTextInput
                key={index}
                ref={(input) => { otpInputs.current[index] = input; }}
                style={styles.otpBox}
                value={otp[index]?.trim() || ""}
                onChangeText={(value) => updateOtpDigit(value, index)}
                onKeyPress={({ nativeEvent }) => {
                  if (nativeEvent.key === "Backspace" && !otp[index] && index > 0) {
                    otpInputs.current[index - 1]?.focus();
                  }
                }}
                keyboardType="number-pad"
                maxLength={6}
                textContentType={index === 0 ? "oneTimeCode" : "none"}
                accessibilityLabel={`Verification code digit ${index + 1}`}
                selectTextOnFocus
              />
            ))}
          </View>
          <Text style={styles.label}>New Password</Text>
          <View style={styles.passwordInputContainer}>
            <TextInput
              style={[styles.input, styles.passwordInput]}
              placeholder="At least 8 characters"
              placeholderTextColor="#999"
              value={password}
              onChangeText={setPassword}
              secureTextEntry={!showPassword}
            />
            <TouchableOpacity
              accessibilityRole="button"
              accessibilityLabel={showPassword ? "Hide new password" : "Show new password"}
              onPress={() => setShowPassword((visible) => !visible)}
              style={styles.passwordVisibilityButton}
            >
              <Ionicons name={showPassword ? "eye-off-outline" : "eye-outline"} size={20} color="#7B8580" />
            </TouchableOpacity>
          </View>
          <Text style={styles.label}>Confirm New Password</Text>
          <View style={styles.passwordInputContainer}>
            <TextInput
              style={[styles.input, styles.passwordInput]}
              placeholder="Re-enter your new password"
              placeholderTextColor="#999"
              value={confirmPassword}
              onChangeText={setConfirmPassword}
              secureTextEntry={!showConfirmPassword}
            />
            <TouchableOpacity
              accessibilityRole="button"
              accessibilityLabel={showConfirmPassword ? "Hide confirmed password" : "Show confirmed password"}
              onPress={() => setShowConfirmPassword((visible) => !visible)}
              style={styles.passwordVisibilityButton}
            >
              <Ionicons name={showConfirmPassword ? "eye-off-outline" : "eye-outline"} size={20} color="#7B8580" />
            </TouchableOpacity>
          </View>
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

        {/* <View style={styles.footer}>
          <Text style={styles.footerText}>Remember your password? </Text>
          <Link href="/(auth)/signin" style={styles.link}>Sign In</Link>
        </View> */}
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
  brandLogo: {
    width: 190,
    height: 42,
    alignSelf: "center",
    marginBottom: 32,
    transform: [{ translateY: -18 }],
  },
  heading: {
    color: COLORS.green,
    fontWeight: "500",
    textAlign: "left",
  },
  subtitle: {
    color: "#7B8580",
    fontSize: 14,
    marginTop: 8,
    marginBottom: 28,
    lineHeight: 21,
  },
  codeSubtitle: {
    color: "#667085",
    fontSize: 14,
    textAlign: "left",
    marginTop: 8,
    marginBottom: 26,
  },
  emailBadge: {
    alignSelf: "flex-start",
    maxWidth: "100%",
    borderWidth: 1,
    borderColor: "#D5EBE2",
    backgroundColor: "#F4FAF7",
    borderRadius: 20,
    paddingHorizontal: 14,
    paddingVertical: 8,
    marginBottom: 26,
  },
  emailBadgeText: {
    color: "#40556F",
    fontSize: 13,
    fontWeight: "600",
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
  otpRow: {
    flexDirection: "row",
    gap: 8,
    marginBottom: 22,
  },
  otpBox: {
    flex: 1,
    height: 56,
    borderWidth: 1,
    borderColor: "#D0D5DD",
    borderRadius: 12,
    backgroundColor: "#FFFFFF",
    color: COLORS.darkText,
    fontSize: 20,
    fontWeight: "600",
    textAlign: "center",
    padding: 0,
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
