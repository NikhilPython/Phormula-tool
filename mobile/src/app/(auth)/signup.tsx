import React, { useEffect, useRef, useState } from "react";
import {
    View,
    TouchableOpacity,
    StyleSheet,
    KeyboardAvoidingView,
    Platform,
    Alert,
    ScrollView,
    ActivityIndicator,
    Image,
    Pressable,
    TextInput as NativeTextInput,
} from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Text, TextInput } from "../../components/typography";
import Heading from "../../components/ui/Heading";
import { Link, useRouter } from "expo-router";
import { API_BASE_URL } from "../../constants/config";
import { useAuth } from "../../services/auth/AuthContext";
import { COLORS } from "../../constants/colors";
import { ALL_COUNTRIES, type CountryCode } from "../../constants/countryCodes";

const PRIORITY_CODES = ["US", "IN", "GB", "CA"];
const PRIORITY_COUNTRIES = ALL_COUNTRIES.filter((country) => PRIORITY_CODES.includes(country.code));
const OTHER_COUNTRIES = ALL_COUNTRIES.filter((country) => !PRIORITY_CODES.includes(country.code));

const countryCodeToFlagEmoji = (iso2: string) => iso2
    .toUpperCase()
    .replace(/./g, (character) => String.fromCodePoint(127397 + character.charCodeAt(0)));

export default function SignUpScreen() {
    const router = useRouter();
    const { signIn } = useAuth();
    const [name, setName] = useState("");
    const [phone, setPhone] = useState("");
    const [phoneCountry, setPhoneCountry] = useState<CountryCode>(
        ALL_COUNTRIES.find((country) => country.code === "US") ?? ALL_COUNTRIES[0],
    );
    const [showCountryPicker, setShowCountryPicker] = useState(false);
    const [countryPickerTop, setCountryPickerTop] = useState(0);
    const [email, setEmail] = useState("");
    const [password, setPassword] = useState("");
    const [confirmPassword, setConfirmPassword] = useState("");
    const [acceptedTerms, setAcceptedTerms] = useState(false);
    const [showPassword, setShowPassword] = useState(false);
    const [showConfirmPassword, setShowConfirmPassword] = useState(false);
    const [otp, setOtp] = useState("");
    const [awaitingVerification, setAwaitingVerification] = useState(false);
    const [submitting, setSubmitting] = useState(false);
    const [resending, setResending] = useState(false);
    const [resendSeconds, setResendSeconds] = useState(60);
    const otpInputs = useRef<Array<React.ElementRef<typeof NativeTextInput> | null>>([]);
    const isSignUpDisabled = !name.trim() || !phone.trim() || !email.trim() || !password || !confirmPassword || !acceptedTerms || submitting;
    const isVerifyDisabled = otp.length !== 6 || submitting;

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
                phone_number: `${phoneCountry.label}${phone.trim()}`,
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
            await signIn(email.trim().toLowerCase(), password, true);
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
                nestedScrollEnabled
                keyboardShouldPersistTaps="handled"
            >
                <Image
                    source={require("../../../assets/images/phormula-logo.png")}
                    style={styles.brandLogo}
                    resizeMode="contain"
                    accessibilityLabel="Phormula logo"
                />
                <Heading variant="auth" style={styles.heading}>
                    {awaitingVerification ? "Verify Your Email" : "Create Account"}
                </Heading>
                <Text style={styles.subtitle}>
                    {awaitingVerification ? `Enter the 6-digit code sent to ${email.trim().toLowerCase()}.` : "Get started with your account."}
                </Text>

                {awaitingVerification ? <>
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
                                    if (nativeEvent.key === "Backspace" && !otp[index]?.trim() && index > 0) {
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
                    <TouchableOpacity style={[styles.button, isVerifyDisabled && styles.buttonDisabled]} onPress={handleVerify} disabled={isVerifyDisabled}>
                        {submitting ? <ActivityIndicator color="#FFFFFF" /> : <Text style={styles.buttonText}>Verify Email</Text>}
                    </TouchableOpacity>
                    <TouchableOpacity disabled={resendSeconds > 0 || resending || submitting} onPress={handleResend} style={styles.resendButton}>
                        <Text style={styles.link}>{resending ? "Sending…" : resendSeconds > 0 ? `Resend code in ${resendSeconds}s` : "Resend code"}</Text>
                    </TouchableOpacity>
                </> : <>

                <View style={styles.fieldRow}>
                    <View style={styles.halfField}>
                        <Text style={styles.label}>Full Name</Text>
                        <TextInput
                            style={styles.input}
                            placeholder="Enter your Full Name"
                            placeholderTextColor="#999"
                            value={name}
                            onChangeText={setName}
                            autoCapitalize="words"
                        />
                    </View>
                    <View style={styles.halfField}>
                        <Text style={styles.label}>Email</Text>
                        <TextInput
                            style={styles.input}
                            placeholder="Enter your Email"
                            placeholderTextColor="#999"
                            value={email}
                            onChangeText={setEmail}
                            keyboardType="email-address"
                            autoCapitalize="none"
                            autoCorrect={false}
                        />
                    </View>
                </View>

                <Text style={styles.label}>Phone Number</Text>
                <View
                    style={styles.phoneFieldContainer}
                    onLayout={(event) => setCountryPickerTop(event.nativeEvent.layout.y + 52)}
                >
                <View style={styles.phoneInputRow}>
                    <TouchableOpacity
                        accessibilityRole="button"
                        accessibilityLabel={`Country code ${phoneCountry.label}; change country`}
                        accessibilityState={{ expanded: showCountryPicker }}
                        onPress={() => setShowCountryPicker((open) => !open)}
                        style={styles.countryCodeButton}
                    >
                        <Text style={styles.countryFlag}>{countryCodeToFlagEmoji(phoneCountry.code)}</Text>
                        <Text style={styles.countryDialCode}>{phoneCountry.label}</Text>
                        <Ionicons name="chevron-down" size={15} color="#526179" />
                    </TouchableOpacity>
                    <View style={styles.phoneDivider} />
                    <TextInput
                        style={styles.phoneInput}
                        placeholder="Enter Phone Number"
                        placeholderTextColor="#999"
                        value={phone}
                        onChangeText={setPhone}
                        keyboardType="phone-pad"
                    />
                </View>
                </View>
                {showCountryPicker ? (
                    <>
                        <Pressable
                            style={styles.countryDropdownDismissArea}
                            onPress={() => setShowCountryPicker(false)}
                            accessibilityLabel="Close country code list"
                        />
                        <View style={[styles.countryDropdown, { top: countryPickerTop }]}>
                            <ScrollView
                                style={styles.countryDropdownList}
                                nestedScrollEnabled
                                scrollEnabled
                                keyboardShouldPersistTaps="always"
                                showsVerticalScrollIndicator
                                persistentScrollbar
                            >
                                {[...PRIORITY_COUNTRIES, ...OTHER_COUNTRIES].map((country) => (
                                    <TouchableOpacity
                                        key={country.code}
                                        style={styles.countryDropdownOption}
                                        onPress={() => {
                                            setPhoneCountry(country);
                                            setPhone("");
                                            setShowCountryPicker(false);
                                        }}
                                    >
                                        <Text style={styles.countryFlag}>{countryCodeToFlagEmoji(country.code)}</Text>
                                        <Text numberOfLines={1} style={styles.countryDropdownName}>{country.name}</Text>
                                        <Text style={styles.countryDropdownDialCode}>{country.label}</Text>
                                    </TouchableOpacity>
                                ))}
                            </ScrollView>
                        </View>
                    </>
                ) : null}

                <View style={styles.fieldRow}>
                    <View style={styles.halfField}>
                        <Text style={styles.label}>Password</Text>
                        <View style={styles.passwordInputContainer}>
                            <TextInput
                                style={[styles.input, styles.passwordInput]}
                                placeholder="Password"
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
                                <Ionicons name={showPassword ? "eye-off-outline" : "eye-outline"} size={20} color="#667085" />
                            </TouchableOpacity>
                        </View>
                    </View>
                    <View style={styles.halfField}>
                        <Text style={styles.label}>Confirm Password</Text>
                        <View style={styles.passwordInputContainer}>
                            <TextInput
                                style={[styles.input, styles.passwordInput]}
                                placeholder="Confirm"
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
                                <Ionicons name={showConfirmPassword ? "eye-off-outline" : "eye-outline"} size={20} color="#667085" />
                            </TouchableOpacity>
                        </View>
                    </View>
                </View>

                <TouchableOpacity
                    accessibilityRole="checkbox"
                    accessibilityState={{ checked: acceptedTerms }}
                    onPress={() => setAcceptedTerms((accepted) => !accepted)}
                    style={styles.termsRow}
                >
                    <Ionicons
                        name={acceptedTerms ? "checkbox" : "square-outline"}
                        size={19}
                        color={acceptedTerms ? COLORS.darkBlue : "#98A2B3"}
                    />
                    <Text style={styles.termsText}>
                        By creating an account you agree to the <Text style={styles.termsEmphasis}>Terms and Conditions</Text>, and our <Text style={styles.termsEmphasis}>Privacy Policy</Text>.
                    </Text>
                </TouchableOpacity>

                <TouchableOpacity style={[styles.button, isSignUpDisabled && styles.buttonDisabled]} onPress={handleSignUp} disabled={isSignUpDisabled}>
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
        position: "relative",
        flexGrow: 1,
        justifyContent: "center",
        padding: 24,
        paddingBottom: 84,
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
    required: {
        color: "#E5484D",
    },
    fieldRow: {
        flexDirection: "row",
        gap: 12,
    },
    halfField: {
        flex: 1,
        minWidth: 0,
    },
    input: {
        width: "100%",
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
    phoneInputRow: {
        height: 52,
        flexDirection: "row",
        alignItems: "center",
        borderWidth: 1,
        borderColor: "#DDE5E0",
        borderRadius: 10,
        backgroundColor: "#FFFFFF",
        marginBottom: 20,
    },
    phoneFieldContainer: {
        width: "100%",
    },
    countryCodeButton: {
        height: "100%",
        flexDirection: "row",
        alignItems: "center",
        gap: 6,
        paddingHorizontal: 10,
    },
    countryFlag: {
        fontSize: 16,
    },
    countryDialCode: {
        color: "#344054",
        fontSize: 13,
    },
    countryDropdownDismissArea: {
        position: "absolute",
        top: 0,
        right: 0,
        bottom: 0,
        left: 0,
        zIndex: 10,
        elevation: 1,
    },
    countryDropdown: {
        position: "absolute",
        left: 24,
        right: 24,
        height: 224,
        borderWidth: 1,
        borderColor: "#DDE5E0",
        borderRadius: 10,
        backgroundColor: "#FFFFFF",
        overflow: "hidden",
        zIndex: 20,
        elevation: 8,
    },
    countryDropdownList: {
        flex: 1,
    },
    countryDropdownOption: {
        minHeight: 42,
        flexDirection: "row",
        alignItems: "center",
        gap: 9,
        paddingHorizontal: 10,
        borderBottomWidth: StyleSheet.hairlineWidth,
        borderBottomColor: "#EEF1EF",
    },
    countryDropdownName: {
        flex: 1,
        color: COLORS.darkText,
        fontSize: 13,
    },
    countryDropdownDialCode: {
        color: COLORS.mutedText,
        fontSize: 13,
    },
    phoneDivider: {
        height: 28,
        width: 1,
        backgroundColor: "#DDE5E0",
    },
    phoneInput: {
        flex: 1,
        height: "100%",
        color: "#26352E",
        fontSize: 14,
        paddingHorizontal: 12,
    },
    passwordInputContainer: {
        position: "relative",
    },
    passwordInput: {
        paddingRight: 48,
        fontSize: 13,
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
    termsRow: {
        flexDirection: "row",
        alignItems: "flex-start",
        gap: 8,
        marginTop: -2,
        marginBottom: 14,
    },
    termsText: {
        flex: 1,
        color: "#667085",
        fontSize: 11,
        lineHeight: 17,
    },
    termsEmphasis: {
        color: COLORS.darkText,
        fontWeight: "600",
    },
    button: {
        height: 52,
        backgroundColor: COLORS.darkBlue,
        borderRadius: 10,
        alignItems: "center",
        justifyContent: "center",
        marginTop: 8,
    },
    buttonText: {
        color: COLORS.lightYellow,
        fontSize: 15,
        fontWeight: "700",
    },
    buttonDisabled: { opacity: 0.55 },
    resendButton: { alignItems: "center", padding: 14 },
    footer: {
        position: "absolute",
        bottom: 36,
        left: 24,
        right: 24,
        flexDirection: "row",
        justifyContent: "center",
    },
    footerText: {
        color: "#7B8580",
        fontSize: 14,
    },
    link: {
        color: COLORS.green,
        fontWeight: "700",
        fontSize: 14,
    },
});
