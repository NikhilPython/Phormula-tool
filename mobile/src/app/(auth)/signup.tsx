import React, { useEffect, useState } from "react";
import {
    View,
    TouchableOpacity,
    StyleSheet,
    KeyboardAvoidingView,
    Platform,
    Alert,
    ScrollView,
    ActivityIndicator,
} from "react-native";
import { Text, TextInput } from "../../components/typography";
import Heading from "../../components/ui/Heading";
import { Link, useRouter } from "expo-router";
import { API_BASE_URL } from "../../constants/config";
import { useAuth } from "../../services/auth/AuthContext";

export default function SignUpScreen() {
    const router = useRouter();
    const { signIn } = useAuth();
    const [name, setName] = useState("");
    const [phone, setPhone] = useState("");
    const [email, setEmail] = useState("");
    const [password, setPassword] = useState("");
    const [confirmPassword, setConfirmPassword] = useState("");
    const [otp, setOtp] = useState("");
    const [awaitingVerification, setAwaitingVerification] = useState(false);
    const [submitting, setSubmitting] = useState(false);
    const [resending, setResending] = useState(false);
    const [resendSeconds, setResendSeconds] = useState(60);

    useEffect(() => {
        if (!awaitingVerification || resendSeconds <= 0) return;
        const timer = setInterval(() => setResendSeconds((seconds) => Math.max(0, seconds - 1)), 1000);
        return () => clearInterval(timer);
    }, [awaitingVerification, resendSeconds]);

    const postAuth = async (path: string, body: Record<string, string>) => {
        const response = await fetch(`${API_BASE_URL}${path}`, {
            method: "POST",
            headers: { "Content-Type": "application/json", Accept: "application/json" },
            body: JSON.stringify(body),
        });
        const payload = await response.json().catch(() => null);
        if (!response.ok || payload?.success === false) {
            throw new Error(payload?.message || payload?.error || `Request failed (${response.status})`);
        }
        return payload;
    };

    const handleSignUp = async () => {
        if (!name.trim() || !email.trim() || !password || !confirmPassword) {
            Alert.alert("Missing details", "Please complete all fields.");
            return;
        }

        if (password.length < 8) {
            Alert.alert("Invalid password", "Password must be at least 8 characters.");
            return;
        }

        if (password !== confirmPassword) {
            Alert.alert("Password mismatch", "Your passwords do not match.");
            return;
        }
        if (!phone.trim()) {
            Alert.alert("Missing phone number", "Please enter your phone number.");
            return;
        }
        try {
            setSubmitting(true);
            const result = await postAuth("/register", {
                name: name.trim(), email: email.trim().toLowerCase(), password,
                phone_number: phone.trim(),
            });
            if (result?.requires_verification) {
                setAwaitingVerification(true);
                setResendSeconds(Number(result.resend_available_in_seconds) || 60);
                Alert.alert("Check your email", "We sent you a 6-digit verification code.");
            } else {
                throw new Error(result?.message || "Registration could not be completed.");
            }
        } catch (error) {
            Alert.alert("Sign Up Failed", error instanceof Error ? error.message : "Unable to create your account.");
        } finally {
            setSubmitting(false);
        }
    };

    const handleVerify = async () => {
        if (!/^\d{6}$/.test(otp)) {
            Alert.alert("Invalid code", "Enter the 6-digit code sent to your email.");
            return;
        }
        try {
            setSubmitting(true);
            await postAuth("/verify-email-otp", { email: email.trim().toLowerCase(), otp });
            await signIn(email.trim().toLowerCase(), password);
            router.replace("/(tabs)/dashboard");
        } catch (error) {
            Alert.alert("Verification Failed", error instanceof Error ? error.message : "Unable to verify your email.");
        } finally {
            setSubmitting(false);
        }
    };

    const handleResend = async () => {
        try {
            setResending(true);
            const result = await postAuth("/resend-verification-otp", { email: email.trim().toLowerCase() });
            setResendSeconds(Number(result.resend_available_in_seconds) || 60);
            Alert.alert("Code sent", "A new verification code has been sent.");
        } catch (error) {
            Alert.alert("Could Not Resend Code", error instanceof Error ? error.message : "Please try again.");
        } finally {
            setResending(false);
        }
    };

    return (
        <KeyboardAvoidingView
            style={styles.container}
            behavior={Platform.OS === "ios" ? "padding" : undefined}
        >
            <ScrollView
                contentContainerStyle={styles.content}
                keyboardShouldPersistTaps="handled"
            >
                <Text style={styles.brand}>PHORMULA</Text>
                <Heading variant="auth">{awaitingVerification ? "Verify Your Email" : "Create Account"}</Heading>
                <Text style={styles.subtitle}>
                    {awaitingVerification ? `Enter the 6-digit code sent to ${email.trim().toLowerCase()}.` : "Get started with your Phormula business dashboard."}
                </Text>

                {awaitingVerification ? <>
                    <Text style={styles.label}>Verification Code</Text>
                    <TextInput style={styles.input} placeholder="6-digit code" placeholderTextColor="#999" value={otp} onChangeText={(value) => setOtp(value.replace(/\D/g, "").slice(0, 6))} keyboardType="number-pad" maxLength={6} autoComplete="one-time-code" />
                    <TouchableOpacity style={[styles.button, submitting && styles.buttonDisabled]} onPress={handleVerify} disabled={submitting}>
                        {submitting ? <ActivityIndicator color="#FFFFFF" /> : <Text style={styles.buttonText}>Verify Email</Text>}
                    </TouchableOpacity>
                    <TouchableOpacity disabled={resendSeconds > 0 || resending} onPress={handleResend} style={styles.resendButton}>
                        <Text style={styles.link}>{resending ? "Sending…" : resendSeconds > 0 ? `Resend code in ${resendSeconds}s` : "Resend code"}</Text>
                    </TouchableOpacity>
                </> : <>

                <Text style={styles.label}>Full Name</Text>
                <TextInput
                    style={styles.input}
                    placeholder="Enter your full name"
                    placeholderTextColor="#999"
                    value={name}
                    onChangeText={setName}
                />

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
                />

                <Text style={styles.label}>Phone Number</Text>
                <TextInput style={styles.input} placeholder="Enter your phone number" placeholderTextColor="#999" value={phone} onChangeText={setPhone} keyboardType="phone-pad" />

                <Text style={styles.label}>Password</Text>
                <TextInput
                    style={styles.input}
                    placeholder="Create a password"
                    placeholderTextColor="#999"
                    value={password}
                    onChangeText={setPassword}
                    secureTextEntry
                />

                <Text style={styles.label}>Confirm Password</Text>
                <TextInput
                    style={styles.input}
                    placeholder="Confirm your password"
                    placeholderTextColor="#999"
                    value={confirmPassword}
                    onChangeText={setConfirmPassword}
                    secureTextEntry
                />

                <TouchableOpacity style={[styles.button, submitting && styles.buttonDisabled]} onPress={handleSignUp} disabled={submitting}>
                    {submitting ? <ActivityIndicator color="#FFFFFF" /> : <Text style={styles.buttonText}>Create Account</Text>}
                </TouchableOpacity>

                </>}

                <View style={styles.footer}>
                    <Text style={styles.footerText}>Already have an account? </Text>
                    <Link href="/(auth)/signin" style={styles.link}>
                        Sign In
                    </Link>
                </View>
            </ScrollView>
        </KeyboardAvoidingView>
    );
}

const styles = StyleSheet.create({
    container: {
        flex: 1,
        backgroundColor: "#F7F9F8",
    },
    content: {
        flexGrow: 1,
        justifyContent: "center",
        padding: 24,
        width: "100%",
        maxWidth: 488,
        alignSelf: "center",
    },
    brand: {
        color: "#5EA68E",
        fontSize: 24,
        fontWeight: "800",
        letterSpacing: 2,
        marginBottom: 28,
    },
    subtitle: {
        color: "#7B8580",
        fontSize: 14,
        marginTop: 8,
        marginBottom: 25,
    },
    label: {
        color: "#34423C",
        fontSize: 13,
        fontWeight: "600",
        marginBottom: 8,
    },
    input: {
        height: 50,
        borderWidth: 1,
        borderColor: "#DDE5E0",
        borderRadius: 10,
        paddingHorizontal: 14,
        backgroundColor: "#FFFFFF",
        color: "#26352E",
        marginBottom: 17,
        fontSize: 14,
    },
    button: {
        height: 52,
        backgroundColor: "#5EA68E",
        borderRadius: 10,
        alignItems: "center",
        justifyContent: "center",
        marginTop: 8,
    },
    buttonText: {
        color: "#FFFFFF",
        fontSize: 15,
        fontWeight: "700",
    },
    buttonDisabled: { opacity: 0.7 },
    resendButton: { alignItems: "center", padding: 14 },
    footer: {
        flexDirection: "row",
        justifyContent: "center",
        marginTop: 24,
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
