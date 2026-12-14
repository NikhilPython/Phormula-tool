import { useEffect, useMemo, useState } from "react";
import {
  ActivityIndicator,
  Alert,
  KeyboardAvoidingView,
  Modal,
  Platform,
  ScrollView,
  StyleSheet,
  TouchableOpacity,
  View,
} from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { SafeAreaView } from "react-native-safe-area-context";
import { Text, TextInput } from "../typography";
import Heading from "../ui/Heading";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";

type ApiProfile = Record<string, any>;
type Role = "MARKETING" | "ACCOUNTANT" | "INVENTORY";
type CountryAccess = Record<string, string[]>;

const MODULES = [
  "LIVE_DASHBOARD",
  "FINANCE_DASHBOARDS",
  "BUSINESS_INTELLIGENCE",
  "INVENTORY_PLANNING",
] as const;

const ROLES: Array<{ label: string; value: Role }> = [
  { label: "Marketing", value: "MARKETING" },
  { label: "Accountant", value: "ACCOUNTANT" },
  { label: "Inventory", value: "INVENTORY" },
];

const COUNTRIES = [
  { label: "United States", value: "US" },
  { label: "United Kingdom", value: "UK" },
  { label: "Canada", value: "CA" },
  { label: "Germany", value: "DE" },
];

const COUNTRY_MARKETPLACES: Record<string, string[]> = {
  US: ["ATVPDKIKX0DER"],
  UK: ["A1F83G8C2ARO7P"],
  CA: ["A2EUQ1WTGCTBG2"],
  DE: ["A1PA6795UKMFR9"],
};

function displayModule(module: string) {
  return module.toLowerCase().replace(/_/g, " ").replace(/\b\w/g, (letter) => letter.toUpperCase());
}

export default function AddMemberDialog({
  visible,
  token,
  profile,
  marketplaceIds,
  onClose,
  onAdded,
}: {
  visible: boolean;
  token: string | null;
  profile: ApiProfile;
  marketplaceIds: string[];
  onClose: () => void;
  onAdded: (invitationSent: boolean) => void;
}) {
  const [name, setName] = useState("");
  const [email, setEmail] = useState("");
  const [role, setRole] = useState<Role>("MARKETING");
  const [countryAccess, setCountryAccess] = useState<CountryAccess>({});
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");

  const availableCountries = useMemo(() => {
    const marketplaceAccess = [
      ...marketplaceIds,
      ...(Array.isArray(profile.marketplace_ids) ? profile.marketplace_ids : []),
      ...(Array.isArray(profile.marketplaces) ? profile.marketplaces : []),
      ...(Array.isArray(profile.connected_marketplaces) ? profile.connected_marketplaces : []),
    ].map(String);
    const countryAccessFromApi = [
      ...(Array.isArray(profile.countries) ? profile.countries : []),
      ...(Array.isArray(profile.connected_countries) ? profile.connected_countries : []),
      ...(Array.isArray(profile.integrated_countries) ? profile.integrated_countries : []),
    ].map((country: unknown) => String(country).trim().toUpperCase());

    return COUNTRIES.filter((country) =>
      countryAccessFromApi.includes(country.value) ||
      COUNTRY_MARKETPLACES[country.value].some((id) => marketplaceAccess.includes(id))
    );
  }, [marketplaceIds, profile]);

  useEffect(() => {
    if (visible) return;
    setName("");
    setEmail("");
    setRole("MARKETING");
    setCountryAccess({});
    setSaving(false);
    setError("");
  }, [visible]);

  const ownerEmail = String(profile.owner_email || profile.email || "").trim().toLowerCase();
  const isSelfAdd = Boolean(ownerEmail && email.trim().toLowerCase() === ownerEmail);
  const hasSelectedAccess = Object.values(countryAccess).some((modules) => modules.length > 0);

  const toggleCountry = (countryCode: string) => {
    setCountryAccess((current) => {
      if (current[countryCode]) {
        const next = { ...current };
        delete next[countryCode];
        return next;
      }
      return { ...current, [countryCode]: [] };
    });
  };

  const toggleModule = (countryCode: string, module: string) => {
    setCountryAccess((current) => {
      const selected = current[countryCode] || [];
      const modules = selected.includes(module)
        ? selected.filter((item) => item !== module)
        : [...selected, module];
      return { ...current, [countryCode]: modules };
    });
  };

  const saveMember = async () => {
    setError("");
    if (!name.trim()) { setError("Name is required."); return; }
    if (!email.trim()) { setError("Email is required."); return; }
    if (!email.trim().includes("@")) { setError("Enter a valid email address."); return; }
    if (isSelfAdd) { setError("You cannot add yourself as a member."); return; }
    if (availableCountries.length === 0) { setError("No connected countries found. Connect a marketplace from desktop before adding a member."); return; }
    if (Object.keys(countryAccess).length === 0) { setError("Select at least one country."); return; }
    if (!hasSelectedAccess) { setError("Select at least one section for at least one country."); return; }
    if (!token) { setError("Your session has expired. Please sign in again."); return; }

    const selectedCountries = Object.entries(countryAccess).filter(([, modules]) => modules.length > 0);
    const modules = Array.from(new Set(selectedCountries.flatMap(([, selected]) => selected)));
    const marketplaces = selectedCountries.flatMap(([country]) => COUNTRY_MARKETPLACES[country] || []);

    try {
      setSaving(true);
      const response = await fetch(`${API_BASE_URL}/add_member`, {
        method: "POST",
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
        body: JSON.stringify({
          member_name: name.trim(),
          email: email.trim().toLowerCase(),
          marketplaces,
          modules,
          country_access: Object.fromEntries(selectedCountries),
          role,
        }),
      });
      const result = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(result?.error || result?.message || "Failed to add member.");
      onAdded(result?.email_sent === true);
    } catch (saveError) {
      setError(saveError instanceof Error ? saveError.message : "Something went wrong.");
    } finally {
      setSaving(false);
    }
  };

  return (
    <Modal visible={visible} animationType="slide" presentationStyle="pageSheet" onRequestClose={() => { if (!saving) onClose(); }}>
      <SafeAreaView style={styles.safeArea}>
        <KeyboardAvoidingView style={styles.flex} behavior={Platform.OS === "ios" ? "padding" : undefined}>
          <View style={styles.header}>
            <View style={styles.headerCopy}>
              <Heading variant="section">Add team member</Heading>
              <Text style={styles.subtitle}>Choose the countries and sections this member can access.</Text>
            </View>
            <TouchableOpacity accessibilityLabel="Close add member" disabled={saving} onPress={onClose} style={styles.closeButton}>
              <Ionicons name="close" size={22} color={COLORS.charcoal} />
            </TouchableOpacity>
          </View>

          <ScrollView style={styles.flex} contentContainerStyle={styles.content} keyboardShouldPersistTaps="handled">
            <Text style={styles.label}>Name <Text style={styles.required}>*</Text></Text>
            <TextInput value={name} onChangeText={setName} placeholder="Member Name" style={styles.input} autoCapitalize="words" />
            <Text style={styles.label}>Email address <Text style={styles.required}>*</Text></Text>
            <TextInput value={email} onChangeText={setEmail} placeholder="member@company.com" style={styles.input} keyboardType="email-address" autoCapitalize="none" />
            {isSelfAdd ? <Text style={styles.inlineError}>You cannot add yourself as a member.</Text> : null}

            <Text style={styles.label}>Role</Text>
            <View style={styles.roleOptions}>
              {ROLES.map((option) => (
                <TouchableOpacity key={option.value} onPress={() => setRole(option.value)} style={[styles.roleOption, role === option.value && styles.roleOptionActive]}>
                  <Text style={[styles.roleText, role === option.value && styles.roleTextActive]}>{option.label}</Text>
                </TouchableOpacity>
              ))}
            </View>

            <Text style={styles.label}>Country & section access <Text style={styles.required}>*</Text></Text>
            {availableCountries.length === 0 ? (
              <View style={styles.emptyCountries}><Text style={styles.emptyCountriesText}>No connected countries found. Connect a marketplace from desktop before adding a member.</Text></View>
            ) : availableCountries.map((country) => {
              const selected = country.value in countryAccess;
              const selectedModules = countryAccess[country.value] || [];
              return (
                <View key={country.value} style={[styles.countryCard, selected && styles.countryCardActive]}>
                  <TouchableOpacity style={styles.countryHeader} onPress={() => toggleCountry(country.value)}>
                    <Ionicons name={selected ? "checkbox" : "square-outline"} size={20} color={selected ? COLORS.green : COLORS.mutedText} />
                    <Text style={styles.countryName}>{country.label}</Text>
                  </TouchableOpacity>
                  {selected ? (
                    <View style={styles.moduleList}>
                      {MODULES.map((module) => {
                        const checked = selectedModules.includes(module);
                        return (
                          <TouchableOpacity key={module} style={styles.moduleRow} onPress={() => toggleModule(country.value, module)}>
                            <Ionicons name={checked ? "checkbox" : "square-outline"} size={18} color={checked ? COLORS.green : COLORS.mutedText} />
                            <Text style={styles.moduleLabel}>{displayModule(module)}</Text>
                          </TouchableOpacity>
                        );
                      })}
                    </View>
                  ) : null}
                </View>
              );
            })}

            <View style={styles.note}>
              <Ionicons name="information-circle-outline" size={19} color={COLORS.orange} />
              <Text style={styles.noteText}>Members can only view the sections you grant access to. A temporary password will be sent to their email.</Text>
            </View>
            {error ? <Text style={styles.inlineError}>{error}</Text> : null}
          </ScrollView>

          <View style={styles.footer}>
            <TouchableOpacity disabled={saving} onPress={onClose} style={styles.cancelButton}><Text style={styles.cancelText}>Cancel</Text></TouchableOpacity>
            <TouchableOpacity disabled={saving} onPress={() => void saveMember()} style={[styles.saveButton, saving && styles.buttonDisabled]}>
              {saving ? <ActivityIndicator size="small" color={COLORS.white} /> : <Text style={styles.saveText}>Save Info</Text>}
            </TouchableOpacity>
          </View>
        </KeyboardAvoidingView>
      </SafeAreaView>
    </Modal>
  );
}

const styles = StyleSheet.create({
  safeArea: { flex: 1, backgroundColor: COLORS.bgApp },
  flex: { flex: 1 },
  header: { flexDirection: "row", alignItems: "flex-start", gap: 10, paddingHorizontal: 18, paddingTop: 8, paddingBottom: 15, borderBottomWidth: 1, borderBottomColor: COLORS.lightGray, backgroundColor: COLORS.white },
  headerCopy: { flex: 1, gap: 5 }, subtitle: { color: COLORS.mutedText, fontSize: 12, lineHeight: 17 },
  closeButton: { width: 36, height: 36, borderRadius: 18, alignItems: "center", justifyContent: "center", backgroundColor: COLORS.bgApp },
  content: { padding: 18, paddingBottom: 28, gap: 9 }, label: { marginTop: 8, color: COLORS.darkText, fontSize: 13, fontWeight: "700" }, required: { color: COLORS.red },
  input: { minHeight: 44, paddingHorizontal: 12, paddingVertical: 9, borderRadius: 10, borderWidth: 1, borderColor: COLORS.lightGray, backgroundColor: COLORS.white, color: COLORS.darkText, fontSize: 14 },
  inlineError: { color: COLORS.red, fontSize: 12, lineHeight: 17 }, roleOptions: { flexDirection: "row", flexWrap: "wrap", gap: 7 }, roleOption: { paddingHorizontal: 12, paddingVertical: 9, borderRadius: 10, borderWidth: 1, borderColor: COLORS.lightGray, backgroundColor: COLORS.white }, roleOptionActive: { borderColor: COLORS.green, backgroundColor: "#EAF7F1" }, roleText: { color: COLORS.charcoal, fontSize: 12 }, roleTextActive: { color: COLORS.green, fontWeight: "700" },
  emptyCountries: { padding: 12, borderRadius: 10, borderWidth: 1, borderColor: "#F2D88B", backgroundColor: "#FFF9E8" }, emptyCountriesText: { color: "#7B5A12", fontSize: 12, lineHeight: 17 }, countryCard: { padding: 12, borderRadius: 12, borderWidth: 1, borderColor: COLORS.lightGray, backgroundColor: COLORS.white }, countryCardActive: { borderColor: "#A9D1BE" }, countryHeader: { flexDirection: "row", alignItems: "center", gap: 9 }, countryName: { color: COLORS.darkText, fontSize: 13, fontWeight: "700" }, moduleList: { paddingTop: 10, paddingLeft: 29, gap: 9 }, moduleRow: { flexDirection: "row", alignItems: "center", gap: 8 }, moduleLabel: { color: COLORS.charcoal, fontSize: 12 },
  note: { flexDirection: "row", alignItems: "flex-start", gap: 8, padding: 11, borderRadius: 10, backgroundColor: "#FDF6E4", marginTop: 6 }, noteText: { flex: 1, color: COLORS.charcoal, fontSize: 11, lineHeight: 16 }, footer: { flexDirection: "row", justifyContent: "flex-end", gap: 9, padding: 16, borderTopWidth: 1, borderTopColor: COLORS.lightGray, backgroundColor: COLORS.white }, cancelButton: { minWidth: 94, minHeight: 42, paddingHorizontal: 15, alignItems: "center", justifyContent: "center", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 10 }, cancelText: { color: COLORS.charcoal, fontSize: 13, fontWeight: "600" }, saveButton: { minWidth: 110, minHeight: 42, paddingHorizontal: 15, alignItems: "center", justifyContent: "center", borderRadius: 10, backgroundColor: "#1D4E89" }, saveText: { color: COLORS.white, fontSize: 13, fontWeight: "700" }, buttonDisabled: { opacity: 0.65 },
});
