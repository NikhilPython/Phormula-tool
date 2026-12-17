import { useCallback, useEffect, useMemo, useState } from "react";
import type { ReactNode } from "react";
import {
  ActivityIndicator,
  Alert,
  Image,
  KeyboardAvoidingView,
  Platform,
  ScrollView,
  StyleSheet,
  TouchableOpacity,
  View,
} from "react-native";
import { Ionicons } from "@expo/vector-icons";
import * as DocumentPicker from "expo-document-picker";
import { useRouter } from "expo-router";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { Text, TextInput } from "../components/typography";
import Heading from "../components/ui/Heading";
import { COLORS } from "../constants/colors";
import { API_BASE_URL } from "../constants/config";
import { useAuth } from "../services/auth/AuthContext";
import * as authStorage from "../services/auth/authStorage";

type Profile = Record<string, any>;
type FormState = {
  name: string; phone_number: string; email: string;
  company_name: string; brand_name: string; homeCurrency: string;
  gst_no: string; pan_no: string;
  address_building: string; address_city: string; address_state: string;
  address_country: string; address_zipcode: string;
};

const emptyForm: FormState = {
  name: "", phone_number: "", email: "", company_name: "", brand_name: "",
  homeCurrency: "USD", gst_no: "", pan_no: "", address_building: "",
  address_city: "", address_state: "", address_country: "", address_zipcode: "",
};

const requiredCompanyFields: Array<keyof FormState> = [
  "company_name", "brand_name", "homeCurrency", "address_building",
  "address_city", "address_state", "address_country", "address_zipcode",
];
const PLAN_PAYMENT_STORAGE_KEY = "workspace-plan-paid-v1";

function toForm(profile: Profile): FormState {
  const tax = profile.tax_id || {};
  const address = profile.address || {};
  return {
    name: profile.name || "", phone_number: profile.phone_number || "", email: profile.email || "",
    company_name: profile.company_name || "", brand_name: profile.brand_name || "",
    homeCurrency: profile.homeCurrency || "USD", gst_no: tax.gst_no || "", pan_no: tax.pan_no || "",
    address_building: address.building || "", address_city: address.city || "",
    address_state: address.state || "", address_country: address.country || "",
    address_zipcode: address.zipcode || "",
  };
}

function SectionCard({ title, status, subtitle, children }: { title: string; status?: string; subtitle: string; children: ReactNode }) {
  return (
    <View style={styles.card}>
      <View style={styles.cardHeader}>
        <View style={styles.cardHeaderText}>
          <View style={styles.titleLine}><Heading variant="compact">{title}</Heading>{status ? <Text style={styles.status}>{status}</Text> : null}</View>
          <Text style={styles.cardSubtitle}>{subtitle}</Text>
        </View>
      </View>
      <View style={styles.cardBody}>{children}</View>
    </View>
  );
}

function Field({ label, value, onChangeText, editable = false, keyboardType }: {
  label: string; value: string; onChangeText?: (value: string) => void; editable?: boolean;
  keyboardType?: "default" | "email-address" | "phone-pad";
}) {
  return (
    <View style={styles.field}>
      <Text style={styles.fieldLabel}>{label.toUpperCase()}</Text>
      {editable ? (
        <TextInput value={value} onChangeText={onChangeText} keyboardType={keyboardType} autoCapitalize={keyboardType === "email-address" ? "none" : "sentences"} style={styles.input} />
      ) : <Text style={styles.fieldValue}>{value || "-"}</Text>}
    </View>
  );
}

function ActionButton({ label, onPress, secondary = false, disabled = false, busy = false, compact = false }: {
  label: string; onPress: () => void; secondary?: boolean; disabled?: boolean; busy?: boolean; compact?: boolean;
}) {
  return (
    <TouchableOpacity accessibilityRole="button" disabled={disabled || busy} onPress={onPress} style={[styles.actionButton, compact && styles.compactButton, secondary && styles.secondaryButton, (disabled || busy) && styles.disabledButton]}>
      {busy ? <ActivityIndicator size="small" color={secondary ? COLORS.green : compact ? COLORS.lightYellow : COLORS.white} /> : <Text style={[styles.actionText, secondary && styles.secondaryActionText, compact && styles.compactActionText]}>{label}</Text>}
    </TouchableOpacity>
  );
}

export default function AccountSettingsScreen() {
  const router = useRouter();
  const insets = useSafeAreaInsets();
  const { token, user } = useAuth();
  const [profile, setProfile] = useState<Profile>({});
  const isMember = profile.is_member === true || user?.is_member === true;
  const [amazonMarketplaceIds, setAmazonMarketplaceIds] = useState<string[]>([]);
  const [connectionsLoading, setConnectionsLoading] = useState(true);
  const [form, setForm] = useState<FormState>(emptyForm);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [sendingPasswordReset, setSendingPasswordReset] = useState(false);
  const [selectedSkuFile, setSelectedSkuFile] = useState<DocumentPicker.DocumentPickerAsset | null>(null);
  const [uploadingSku, setUploadingSku] = useState(false);
  const [isPlanPaid, setIsPlanPaid] = useState(false);
  const [editingPersonal, setEditingPersonal] = useState(false);
  const [editingCompany, setEditingCompany] = useState(false);
  const [loadError, setLoadError] = useState("");

  const loadProfile = useCallback(async () => {
    if (!token) { setLoading(false); setLoadError("Authentication token is missing."); return; }
    try {
      setLoading(true); setLoadError("");
      const response = await fetch(`${API_BASE_URL}/get_user_data`, { headers: { Accept: "application/json", Authorization: `Bearer ${token}` } });
      const result = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(result?.error || result?.message || "Failed to load account settings.");
      setProfile(result); setForm(toForm(result));
    } catch (error) {
      setLoadError(error instanceof Error ? error.message : "Failed to load account settings.");
    } finally { setLoading(false); }
  }, [token]);

  useEffect(() => { void loadProfile(); }, [loadProfile]);

  useEffect(() => {
    const accountEmail = String(profile.email || user?.email || "").trim().toLowerCase();
    if (!accountEmail) return;
    let active = true;
    void authStorage.getItemAsync(PLAN_PAYMENT_STORAGE_KEY).then((stored) => {
      const paidAccounts = stored ? JSON.parse(stored) as Record<string, boolean> : {};
      if (active) setIsPlanPaid(Boolean(paidAccounts[accountEmail]));
    }).catch(() => {
      if (active) setIsPlanPaid(false);
    });
    return () => { active = false; };
  }, [profile.email, user?.email]);

  useEffect(() => {
    if (!token) { setAmazonMarketplaceIds([]); setConnectionsLoading(false); return; }
    const controller = new AbortController();
    void fetch(`${API_BASE_URL}/amazon_api/connections`, {
      headers: { Authorization: `Bearer ${token}` },
      signal: controller.signal,
    }).then(async (response) => {
      const result = await response.json().catch(() => ({}));
      if (!controller.signal.aborted && response.ok && result?.success) {
        const ids = (Array.isArray(result.connections) ? result.connections : [])
          .map((connection: Profile) => String(connection?.marketplace_id || ""));
        setAmazonMarketplaceIds(ids);
      } else if (!controller.signal.aborted) {
        setAmazonMarketplaceIds([]);
      }
      if (!controller.signal.aborted) setConnectionsLoading(false);
    }).catch(() => {
      if (!controller.signal.aborted) { setAmazonMarketplaceIds([]); setConnectionsLoading(false); }
    });
    return () => controller.abort();
  }, [token]);

  const setField = (key: keyof FormState, value: string) => setForm((current) => ({ ...current, [key]: value }));

  const save = async (body: Record<string, unknown>, onSuccess: () => void) => {
    if (!token || isMember) return;
    try {
      setSaving(true);
      const response = await fetch(`${API_BASE_URL}/profileupdate`, {
        method: "POST", headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
        body: JSON.stringify(body),
      });
      const result = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(result?.error || result?.message || "Failed to save account details.");
      await loadProfile(); onSuccess();
    } catch (error) {
      Alert.alert("Could not save", error instanceof Error ? error.message : "Please try again.");
    } finally { setSaving(false); }
  };

  const savePersonal = () => {
    if (!form.name.trim() || !form.phone_number.trim()) { Alert.alert("Required details", "Enter your name and phone number."); return; }
    void save({ name: form.name.trim(), phone_number: form.phone_number.trim() }, () => setEditingPersonal(false));
  };

  const saveCompany = () => {
    const missing = requiredCompanyFields.some((key) => !String(form[key]).trim());
    if (missing) { Alert.alert("Required details", "Complete the company name, brand, currency and business address fields."); return; }
    void save({
      company_name: form.company_name.trim(), brand_name: form.brand_name.trim(), homeCurrency: form.homeCurrency,
      tax_id: { gst_no: form.gst_no.trim(), pan_no: form.pan_no.trim() },
      address: { building: form.address_building.trim(), city: form.address_city.trim(), state: form.address_state.trim(), country: form.address_country.trim(), zipcode: form.address_zipcode.trim() },
    }, () => setEditingCompany(false));
  };

  const pickSkuSheet = async () => {
    try {
      const result = await DocumentPicker.getDocumentAsync({
        type: ["text/csv", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"],
        copyToCacheDirectory: true,
        multiple: false,
      });
      if (result.canceled) return;
      const file = result.assets[0];
      if (!file || !/\.(csv|xlsx)$/i.test(file.name)) {
        setSelectedSkuFile(null);
        Alert.alert("Unsupported file", "Choose a CSV or XLSX SKU sheet.");
        return;
      }
      setSelectedSkuFile(file);
    } catch (error) {
      Alert.alert("Could not select file", error instanceof Error ? error.message : "Please try again.");
    }
  };

  const uploadSkuSheet = async () => {
    if (!token || !selectedSkuFile || isMember) return;
    try {
      setUploadingSku(true);
      const formData = new FormData();
      const uploadUrl = `${API_BASE_URL}/multiCountry`;
      let status: number;
      let responseText: string;
      if (Platform.OS === "web") {
        if (!selectedSkuFile.file) throw new Error("The selected file is unavailable. Choose it again.");
        formData.append("file", selectedSkuFile.file, selectedSkuFile.name);
        const response = await fetch(uploadUrl, {
          method: "POST",
          headers: { Authorization: `Bearer ${token}` },
          body: formData,
        });
        status = response.status;
        responseText = await response.text();
      } else {
        formData.append("file", {
          uri: selectedSkuFile.uri,
          name: selectedSkuFile.name,
          type: selectedSkuFile.mimeType || (selectedSkuFile.name.toLowerCase().endsWith(".csv") ? "text/csv" : "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        } as any);
        const uploadResponse = await new Promise<{ status: number; responseText: string }>((resolve, reject) => {
          const request = new XMLHttpRequest();
          request.open("POST", uploadUrl);
          request.setRequestHeader("Authorization", `Bearer ${token}`);
          request.onload = () => resolve({ status: request.status, responseText: request.responseText });
          request.onerror = () => reject(new Error("Network error while uploading the SKU sheet."));
          request.send(formData);
        });
        status = uploadResponse.status;
        responseText = uploadResponse.responseText;
      }
      const result = JSON.parse(responseText || "{}") as Record<string, any>;
      if (status < 200 || status >= 300 || result.success === false || !result.sku_updated_at) throw new Error(result.error || result.message || "No valid products were found in the SKU sheet.");
      setSelectedSkuFile(null);
      await loadProfile();
      Alert.alert("SKU sheet uploaded", "Product and inventory controls are ready.");
    } catch (error) {
      Alert.alert("Upload failed", error instanceof Error ? error.message : "Please try again.");
    } finally {
      setUploadingSku(false);
    }
  };

  const payForPlan = () => {
    Alert.alert("Demo payment", "No charge will be made. Continue to unlock integrations on this device?", [
      { text: "Cancel", style: "cancel" },
      { text: "Continue", onPress: () => {
        void (async () => {
          try {
            const accountEmail = String(profile.email || user?.email || "").trim().toLowerCase();
            if (!accountEmail) throw new Error("Your account email is unavailable.");
            const stored = await authStorage.getItemAsync(PLAN_PAYMENT_STORAGE_KEY);
            const paidAccounts = stored ? JSON.parse(stored) as Record<string, boolean> : {};
            await authStorage.setItemAsync(PLAN_PAYMENT_STORAGE_KEY, JSON.stringify({ ...paidAccounts, [accountEmail]: true }));
            setIsPlanPaid(true);
          } catch (error) {
            Alert.alert("Could not continue", error instanceof Error ? error.message : "Please try again.");
          }
        })();
      } },
    ]);
  };

  const sendPasswordReset = async () => {
    const email = (form.email || user?.email || "").trim().toLowerCase();
    if (!email) { Alert.alert("Email unavailable", "Your account email address is not available."); return; }
    try {
      setSendingPasswordReset(true);
      const response = await fetch(`${API_BASE_URL}/forgot_password`, {
        method: "POST", headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: JSON.stringify({ email }),
      });
      const result = await response.json().catch(() => ({}));
      if (!response.ok || result?.success === false) throw new Error(result?.message || result?.error || "Unable to send a password reset code.");
      router.push({ pathname: "/(auth)/forgot-password", params: { email, codeSent: "1", from: "account-settings" } });
    } catch (error) {
      Alert.alert("Could not reset password", error instanceof Error ? error.message : "Please try again.");
    } finally {
      setSendingPasswordReset(false);
    }
  };

  const isPersonalComplete = Boolean(profile.name?.trim() && profile.phone_number?.trim());
  const address = profile.address || {};
  const isCompanyComplete = Boolean(profile.company_name?.trim() && profile.brand_name?.trim() && profile.homeCurrency?.trim() && address.building?.trim() && address.city?.trim() && address.state?.trim() && address.country?.trim() && address.zipcode?.trim());
  const connectedPlatforms = useMemo(() => [
    { name: "Amazon US", connected: amazonMarketplaceIds.includes("ATVPDKIKX0DER"), flag: require("../../assets/integrations/usFlag.png"), amazonAds: false },
    { name: "Amazon UK", connected: amazonMarketplaceIds.includes("A1F83G8C2ARO7P"), flag: require("../../assets/integrations/ukFlag.png"), amazonAds: false },
    { name: "Amazon Ads", connected: Boolean(profile.amazon_ads_exists), flag: null, amazonAds: true },
  ], [amazonMarketplaceIds, profile.amazon_ads_exists]);
  const hasSkuSheet = Boolean(profile.sku_sheet_exists);
  const hasIntegration = connectedPlatforms.some((item) => item.connected);
  const hasPlanAccess = isPlanPaid || hasIntegration;
  const canAccessProductControls = isCompanyComplete || hasSkuSheet;
  const canAccessIntegrations = hasPlanAccess && (hasSkuSheet || hasIntegration);

  return (
    <KeyboardAvoidingView style={styles.screen} behavior={Platform.OS === "ios" ? "padding" : undefined}>
      <ScrollView contentContainerStyle={[styles.content, { paddingTop: Math.max(insets.top + 12, 24) }]} keyboardShouldPersistTaps="handled">
        <Heading variant="screen">Account Settings</Heading>
        <Text style={styles.pageSubtitle}>Manage your Profile, Country and Integrations.</Text>

        {loading || connectionsLoading ? <View style={styles.center}><ActivityIndicator color={COLORS.green} /><Text style={styles.helper}>Loading account settings…</Text></View> : loadError ? (
          <View style={styles.errorBox}><Text style={styles.errorText}>{loadError}</Text><ActionButton label="Try again" onPress={() => void loadProfile()} secondary /></View>
        ) : (
          <View style={styles.sectionStack}>
            <SectionCard title="1. Personal Details" status={isPersonalComplete ? "Completed" : "Incomplete"} subtitle="Manage your name, phone number and account password.">
              <View style={styles.fieldsGrid}>
                <Field label="Name" value={form.name} editable={editingPersonal} onChangeText={(value) => setField("name", value)} />
                <Field label="Email" value={form.email || user?.email || ""} />
                <Field label="Phone number" value={form.phone_number} editable={editingPersonal} onChangeText={(value) => setField("phone_number", value)} keyboardType="phone-pad" />
              </View>
              <View style={styles.passwordRow}><Ionicons name="lock-closed-outline" size={19} color={COLORS.green} /><View style={styles.passwordCopy}><Text style={styles.memberName}>Password</Text><Text style={styles.memberEmail}>••••••••••</Text><Text style={styles.passwordHint}>A secure verification code will be sent to your registered email.</Text></View><TouchableOpacity accessibilityRole="button" disabled={sendingPasswordReset} onPress={() => void sendPasswordReset()}>{sendingPasswordReset ? <ActivityIndicator size="small" color={COLORS.green} /> : <Text style={styles.resetText}>Reset password</Text>}</TouchableOpacity></View>
              {!isMember && (editingPersonal ? <View style={styles.actions}><ActionButton label="Cancel" secondary onPress={() => { setForm(toForm(profile)); setEditingPersonal(false); }} /><ActionButton label="Save details" busy={saving} onPress={savePersonal} /></View> : <ActionButton label="Edit details" secondary onPress={() => setEditingPersonal(true)} />)}
            </SectionCard>

            <SectionCard title="2. Company Information" status={isCompanyComplete ? "Completed" : "Incomplete"} subtitle="Tell us about your business.">
              <View style={styles.fieldsGrid}>
                <Field label="Company name" value={form.company_name} editable={editingCompany} onChangeText={(value) => setField("company_name", value)} />
                <Field label="Brand name" value={form.brand_name} editable={editingCompany} onChangeText={(value) => setField("brand_name", value)} />
                <Field label="Home currency" value={form.homeCurrency} editable={editingCompany} onChangeText={(value) => setField("homeCurrency", value.toUpperCase())} />
                <Field label="GST No." value={form.gst_no} editable={editingCompany} onChangeText={(value) => setField("gst_no", value.toUpperCase())} />
                <Field label="PAN No." value={form.pan_no} editable={editingCompany} onChangeText={(value) => setField("pan_no", value.toUpperCase())} />
                <Field label="Building / street" value={form.address_building} editable={editingCompany} onChangeText={(value) => setField("address_building", value)} />
                <Field label="City" value={form.address_city} editable={editingCompany} onChangeText={(value) => setField("address_city", value)} />
                <Field label="State" value={form.address_state} editable={editingCompany} onChangeText={(value) => setField("address_state", value)} />
                <Field label="Country / region" value={form.address_country} editable={editingCompany} onChangeText={(value) => setField("address_country", value)} />
                <Field label="Zipcode" value={form.address_zipcode} editable={editingCompany} onChangeText={(value) => setField("address_zipcode", value)} />
              </View>
              {!isMember && (editingCompany ? <View style={styles.actions}><ActionButton label="Cancel" secondary onPress={() => { setForm(toForm(profile)); setEditingCompany(false); }} /><ActionButton label="Save company" busy={saving} onPress={saveCompany} /></View> : <ActionButton label="Edit company details" secondary onPress={() => setEditingCompany(true)} />)}
            </SectionCard>

            {!isMember && !hasIntegration ? <SectionCard title="3. Product & Inventory Controls" status={hasSkuSheet ? "Completed" : canAccessProductControls ? "Ready to upload" : "Locked"} subtitle="Upload your SKU sheet to set up your product catalog and stock.">
              <TouchableOpacity accessibilityRole="button" accessibilityLabel={hasSkuSheet ? "Replace or Update your SKU sheet" : "Choose SKU Sheet"} disabled={!canAccessProductControls || uploadingSku} activeOpacity={0.75} onPress={() => void pickSkuSheet()} style={styles.skuUploadBox}>
                <Ionicons name={canAccessProductControls ? "cloud-outline" : "lock-closed-outline"} size={29} color={canAccessProductControls ? COLORS.green : COLORS.mutedText} />
                <Text style={styles.skuUploadTitle}>{hasSkuSheet ? "Replace or Update your SKU sheet" : canAccessProductControls ? "Upload SKU Sheet" : "SKU Upload Locked"}</Text>
                <Text style={styles.skuUploadHint}>{canAccessProductControls ? "Click to browse · .xlsx, .csv" : "Complete Company Information to unlock"}</Text>
              </TouchableOpacity>
              {selectedSkuFile ? <View style={styles.skuSelectedRow}><Text style={styles.selectedFile} numberOfLines={2}>{selectedSkuFile.name}</Text><ActionButton label="Upload sheet" busy={uploadingSku} onPress={() => void uploadSkuSheet()} /></View> : null}
            </SectionCard> : null}

            <SectionCard title={`${hasIntegration ? 3 : 4}. Plans And Subscription`} status={hasPlanAccess ? "Paid" : hasSkuSheet ? "Payment required" : "Locked"} subtitle="View and manage your plans and subscription details.">
              {hasPlanAccess ? (
                <View style={styles.planStatus}><Ionicons name="checkmark-circle-outline" size={20} color={COLORS.green} /><Text style={styles.planText}>Plan activated</Text></View>
              ) : (
                <View style={styles.planSetup}>
                  {/* <Text style={styles.helper}>{hasSkuSheet ? "Complete the demo payment to unlock integrations. No charge will be made." : "Upload your SKU sheet first to unlock payment."}</Text> */}
                  {!isMember ? <ActionButton label="Pay" compact disabled={!hasSkuSheet} onPress={payForPlan} /> : null}
                </View>
              )}
            </SectionCard>

            <SectionCard title={`${hasIntegration ? 4 : 5}. Integrations`} status={hasIntegration ? "Connected" : canAccessIntegrations ? "Ready to connect" : "Locked"} subtitle="Manage your marketplace integrations below.">
              {!canAccessIntegrations ? <Text style={styles.helper}>{hasSkuSheet ? "Complete the demo payment in Step 4 to unlock integrations." : "Upload your SKU sheet in Step 3 to continue."}</Text> : null}
              <View style={[styles.integrationGrid, !canAccessIntegrations && styles.lockedIntegrations]}>{connectedPlatforms.map((item) => <TouchableOpacity key={item.name} accessibilityRole="button" disabled={!canAccessIntegrations} activeOpacity={item.connected ? 1 : 0.75} onPress={() => {
                if (!item.connected) Alert.alert("Connect on desktop", "To connect another marketplace, please use the desktop app.");
              }} style={styles.integrationCard}>
                <View style={styles.integrationNameRow}>
                  <View style={styles.platformIcon}>{item.amazonAds
                    ? <Image source={require("../../assets/integrations/AmazonAds.jpg")} resizeMode="contain" style={styles.amazonAdsLogo} />
                    : <Ionicons name="logo-amazon" size={24} color={COLORS.darkText} />}</View>
                  <Text style={styles.integrationPlatformName}>{item.name}</Text>
                </View>
                <View style={styles.integrationStatusColumn}>
                  {item.flag ? <Image source={item.flag} resizeMode="contain" style={styles.countryFlag} /> : <View style={styles.flagSpacer} />}
                  <View style={[styles.connectionPill, item.connected && styles.connectedPill]}><Text style={[styles.connectionText, item.connected && styles.connectedText]}>{item.connected ? "Connected" : "Not connected"}</Text></View>
                </View>
              </TouchableOpacity>)}</View>
            </SectionCard>

          </View>
        )}
        <View style={{ height: 32 }} />
      </ScrollView>
    </KeyboardAvoidingView>
  );
}

const styles = StyleSheet.create({
  screen: { flex: 1, backgroundColor: COLORS.bgApp }, content: { padding: 16, paddingTop: 12 },
  pageSubtitle: { color: COLORS.mutedText, fontSize: 14, lineHeight: 20, marginTop: 5, marginBottom: 18 },
  sectionStack: { gap: 14 }, card: { borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 17, overflow: "hidden", backgroundColor: COLORS.bgCard },
  cardHeader: { paddingHorizontal: 16, paddingVertical: 15, borderBottomWidth: 1, borderBottomColor: COLORS.borderLine }, cardHeaderText: { gap: 6 }, titleLine: { flexDirection: "row", alignItems: "center", gap: 9, flexWrap: "wrap" },
  status: { color: COLORS.green, backgroundColor: "#EAF7F1", overflow: "hidden", borderRadius: 20, paddingHorizontal: 9, paddingVertical: 4, fontSize: 10, fontWeight: "700" }, cardSubtitle: { color: COLORS.mutedText, fontSize: 12, lineHeight: 17 }, cardBody: { padding: 16, gap: 16 },
  fieldsGrid: { gap: 15 }, field: { gap: 5 }, fieldLabel: { color: COLORS.mutedText, fontSize: 10, fontWeight: "700", letterSpacing: 0.3 }, fieldValue: { color: COLORS.darkText, fontSize: 14, minHeight: 22 }, input: { minHeight: 42, paddingHorizontal: 11, paddingVertical: 8, color: COLORS.darkText, fontSize: 14, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 10, backgroundColor: "#FCFDFC" },
  passwordRow: { flexDirection: "row", alignItems: "center", gap: 12, padding: 12, borderRadius: 13, borderWidth: 1, borderColor: "#DCECE4", backgroundColor: "#F8FCF9" }, passwordCopy: { flex: 1 }, passwordHint: { color: COLORS.mutedText, fontSize: 10, lineHeight: 14, marginTop: 4 }, resetText: { color: COLORS.green, fontSize: 11, fontWeight: "700" }, memberName: { color: COLORS.darkText, fontSize: 14, fontWeight: "700" }, memberEmail: { color: COLORS.mutedText, fontSize: 12, marginTop: 3 },
  actions: { flexDirection: "row", justifyContent: "flex-end", gap: 9 }, actionButton: { minHeight: 42, minWidth: 108, paddingHorizontal: 14, borderRadius: 11, backgroundColor: COLORS.green, alignItems: "center", justifyContent: "center" }, compactButton: { minHeight: 36, minWidth: 84, paddingHorizontal: 12, backgroundColor: COLORS.darkBlue }, secondaryButton: { backgroundColor: COLORS.bgCard, borderWidth: 1, borderColor: COLORS.lightGray }, disabledButton: { opacity: 0.55 }, actionText: { color: COLORS.white, fontSize: 13, fontWeight: "700" }, secondaryActionText: { color: COLORS.green }, compactActionText: { color: COLORS.lightYellow },
  skuUploadBox: { minHeight: 145, alignItems: "center", justifyContent: "center", padding: 18, borderWidth: 1, borderStyle: "dashed", borderColor: "#B9D8C9", borderRadius: 14, backgroundColor: "#FBFDFC" }, skuUploadTitle: { color: "#37455F", fontSize: 14, fontWeight: "700", textAlign: "center", marginTop: 8 }, skuUploadHint: { color: "#78847E", fontSize: 12, textAlign: "center", marginTop: 5 }, skuSelectedRow: { alignItems: "center", gap: 10 }, selectedFile: { color: COLORS.darkText, fontSize: 12, fontWeight: "600", textAlign: "center" },
  planSetup: { alignItems: "center", gap: 12 }, planStatus: { flexDirection: "row", alignItems: "center", gap: 9 }, planText: { color: COLORS.green, fontSize: 14, fontWeight: "700" }, helper: { color: COLORS.mutedText, fontSize: 13, lineHeight: 19 }, integrationGrid: { gap: 10 }, lockedIntegrations: { opacity: 0.55 }, integrationCard: { width: "100%", flexDirection: "row", alignItems: "center", justifyContent: "space-between", padding: 12, borderWidth: 1, borderColor: "#E1E7E3", borderRadius: 16, backgroundColor: "#FCFDFC" }, integrationNameRow: { flex: 1, flexDirection: "row", alignItems: "center", gap: 11 }, integrationStatusColumn: { alignItems: "flex-end", justifyContent: "center", gap: 6 }, platformIcon: { width: 42, height: 42, alignItems: "center", justifyContent: "center", borderRadius: 13, backgroundColor: COLORS.white, shadowColor: COLORS.shadow, shadowOffset: { width: 0, height: 2 }, shadowOpacity: 0.08, shadowRadius: 4, elevation: 2 }, amazonAdsLogo: { width: 35, height: 35, borderRadius: 8 }, countryFlag: { width: 24, height: 15 }, flagSpacer: { height: 15 }, integrationPlatformName: { color: COLORS.darkText, fontSize: 14, fontWeight: "600" }, connectionPill: { alignSelf: "flex-end", backgroundColor: "#F1F3F2", paddingHorizontal: 9, paddingVertical: 6, borderRadius: 20 }, connectedPill: { backgroundColor: "#EAF7F1" }, connectionText: { fontSize: 10, color: COLORS.mutedText, fontWeight: "700" }, connectedText: { color: COLORS.green },
  center: { padding: 40, alignItems: "center", gap: 12 }, errorBox: { padding: 16, gap: 12, borderWidth: 1, borderColor: "#E7C8C8", borderRadius: 14, backgroundColor: COLORS.bgCard }, errorText: { color: COLORS.red, fontSize: 13 },
});
