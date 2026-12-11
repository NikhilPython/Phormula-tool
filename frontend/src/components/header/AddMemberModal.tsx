"use client";

import React, { useEffect, useMemo, useState } from "react";
import { API_BASE } from "@/config/env";
import { useGetUserDataQuery } from "@/lib/api/profileApi";
import { IoInformationCircleOutline } from "react-icons/io5";

const MODULE_OPTIONS = [
  "LIVE_DASHBOARD",
  "FINANCE_DASHBOARDS",
  "BUSINESS_INTELLIGENCE",
  "INVENTORY_PLANNING",
];

const ROLE_OPTIONS = [
  { label: "Marketing", value: "MARKETING" },
  { label: "Accountant", value: "ACCOUNTANT" },
  { label: "Inventory", value: "INVENTORY" },
] as const;

type RoleOption = (typeof ROLE_OPTIONS)[number]["value"];

type UserDataResponse = {
  owner_email?: string;
  marketplace_ids?: string[];
  marketplaces?: string[];
  connected_marketplaces?: string[];
  countries?: string[];
  connected_countries?: string[];
  integrated_countries?: string[];
};

type AddMemberResponse = {
  error?: string;
  message?: string;
  member_id?: number;
  email_sent?: boolean;
};

export type AddedTeamMember = { id?: number; invitationSent: boolean };

const COUNTRY_OPTIONS = [
  { label: "United States", value: "US" },
  { label: "United Kingdom", value: "UK" },
  { label: "Canada", value: "CA" },
  { label: "Germany", value: "DE" },
];

const COUNTRY_TO_MARKETPLACES: Record<string, string[]> = {
  US: ["ATVPDKIKX0DER"],
  UK: ["A1F83G8C2ARO7P"],
  CA: ["A2EUQ1WTGCTBG2"],
  DE: ["A1PA6795UKMFR9"],
};

const formatLabel = (value: string) =>
  value
    .toLowerCase()
    .replace(/_/g, " ")
    .replace(/\b\w/g, (c) => c.toUpperCase());

export default function AddMemberModal({
  isOpen,
  onClose,
  token,
  onSuccess,
  requiredCountry,
}: {
  isOpen: boolean;
  onClose: () => void;
  token?: string;
  onSuccess?: (member: AddedTeamMember) => void;
  requiredCountry?: string;
}) {
  const [name, setName] = useState("");
  const [email, setEmail] = useState("");
  const requiredCountryCode = requiredCountry?.trim().toUpperCase();
  const [countryAccess, setCountryAccess] = useState<Record<string, string[]>>({});
  const [role, setRole] = useState<RoleOption>("MARKETING");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string>("");
  const [success, setSuccess] = useState<string>("");

  const { data: userData } = useGetUserDataQuery();

  const typedUserData = userData as UserDataResponse | undefined;

  const ownerEmail = (typedUserData?.owner_email ?? "").toLowerCase();

  const integratedMarketplaces = useMemo(() => {
    return [
      ...(Array.isArray(typedUserData?.marketplace_ids)
        ? typedUserData.marketplace_ids
        : []),
      ...(Array.isArray(typedUserData?.marketplaces)
        ? typedUserData.marketplaces
        : []),
      ...(Array.isArray(typedUserData?.connected_marketplaces)
        ? typedUserData.connected_marketplaces
        : []),
    ].map(String);
  }, [typedUserData]);

  const integratedCountries = useMemo(() => {
    const countriesFromApi = [
      ...(Array.isArray(typedUserData?.countries) ? typedUserData.countries : []),
      ...(Array.isArray(typedUserData?.connected_countries)
        ? typedUserData.connected_countries
        : []),
      ...(Array.isArray(typedUserData?.integrated_countries)
        ? typedUserData.integrated_countries
        : []),
    ].map((country) => String(country).trim().toUpperCase());

    const countriesFromMarketplaces = COUNTRY_OPTIONS.filter((country) => {
      const countryMarketplaces = COUNTRY_TO_MARKETPLACES[country.value] || [];

      return countryMarketplaces.some((marketplaceId) =>
        integratedMarketplaces.includes(marketplaceId)
      );
    }).map((country) => country.value);

    return Array.from(
      new Set([...countriesFromApi, ...countriesFromMarketplaces])
    );
  }, [typedUserData, integratedMarketplaces]);

  const availableCountryOptions = useMemo(() => {
    return COUNTRY_OPTIONS.filter((country) =>
      integratedCountries.includes(country.value)
    );
  }, [integratedCountries]);

  useEffect(() => {
    if (!isOpen) {
      setName("");
      setEmail("");
      setCountryAccess({});
      setRole("MARKETING");
      setLoading(false);
      setError("");
      setSuccess("");
    }
  }, [isOpen]);

  useEffect(() => {
    if (!isOpen) return;
    setCountryAccess((prev) => {
      const allowedCountryCodes = new Set(
        availableCountryOptions.map((country) => country.value)
      );

      const next = Object.fromEntries(
        Object.entries(prev).filter(([countryCode]) =>
          allowedCountryCodes.has(countryCode)
        )
      );

      if (requiredCountryCode && allowedCountryCodes.has(requiredCountryCode) && !(requiredCountryCode in next)) {
        next[requiredCountryCode] = ["LIVE_DASHBOARD"];
      }
      return next;
    });
  }, [availableCountryOptions, isOpen, requiredCountryCode]);

  const selectedCountries = useMemo(
    () => Object.keys(countryAccess),
    [countryAccess]
  );

  const selectedModules = useMemo(
    () => Array.from(new Set(Object.values(countryAccess).flat())),
    [countryAccess]
  );

  const selectedMarketplaces = useMemo(() => {
    return selectedCountries.flatMap(
      (countryCode) => COUNTRY_TO_MARKETPLACES[countryCode] || []
    );
  }, [selectedCountries]);

  const hasCountryAccess = selectedCountries.length > 0;

  const hasModuleAccess = Object.values(countryAccess).some(
    (modules) => modules.length > 0
  );
  const hasRequiredCountryAccess = !requiredCountryCode || (countryAccess[requiredCountryCode]?.length ?? 0) > 0;
  const requiredCountryUnavailable = requiredCountryCode && !availableCountryOptions.some(({ value }) => value === requiredCountryCode);

  const isSelfAdd = ownerEmail && email.trim().toLowerCase() === ownerEmail;

  const canSubmit =
    !!name.trim() &&
    !!email.trim() &&
    availableCountryOptions.length > 0 &&
    hasCountryAccess &&
    hasModuleAccess &&
    hasRequiredCountryAccess &&
    !loading &&
    !success &&
    !isSelfAdd;

  const toggleCountry = (countryCode: string) => {
    setCountryAccess((prev) => {
      const next = { ...prev };

      if (next[countryCode]) {
        delete next[countryCode];
      } else {
        next[countryCode] = [];
      }

      return next;
    });
  };

  const toggleCountryModule = (countryCode: string, module: string) => {
    setCountryAccess((prev) => {
      const currentModules = prev[countryCode] || [];

      const nextModules = currentModules.includes(module)
        ? currentModules.filter((m) => m !== module)
        : [...currentModules, module];

      return {
        ...prev,
        [countryCode]: nextModules,
      };
    });
  };

  const handleSave = async () => {
    if (loading || success) return;
    setSuccess("");
    setError("");

    if (!name.trim()) {
      setError("Name is required");
      return;
    }

    if (!email.trim()) {
      setError("Email is required");
      return;
    }

    if (ownerEmail && email.trim().toLowerCase() === ownerEmail) {
      setError("You cannot add yourself as a member.");
      return;
    }

    if (availableCountryOptions.length === 0) {
      setError("No connected countries found. Please connect a marketplace first.");
      return;
    }

    if (!hasCountryAccess) {
      setError("Please select at least one country");
      return;
    }

    if (!hasModuleAccess) {
      setError("Please select at least one section for at least one country");
      return;
    }

    if (!hasRequiredCountryAccess) {
      setError(`Select at least one section for ${requiredCountryCode} to send this action item.`);
      return;
    }

    const cleanedCountryAccess = Object.fromEntries(
      Object.entries(countryAccess).filter(([, modules]) => modules.length > 0)
    );

    if (Object.keys(cleanedCountryAccess).length === 0) {
      setError("Please select at least one section for at least one country");
      return;
    }

    const payload = {
      member_name: name.trim(),
      email: email.trim().toLowerCase(),
      marketplaces: selectedMarketplaces,
      modules: selectedModules,
      country_access: cleanedCountryAccess,
      role,
    };

    try {
      setLoading(true);

      const res = await fetch(`${API_BASE}/add_member`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          ...(token ? { Authorization: `Bearer ${token}` } : {}),
        },
        body: JSON.stringify(payload),
      });

      const data: AddMemberResponse = await res
        .json()
        .catch(() => ({} as AddMemberResponse));

      if (!res.ok) {
        setError(data.error || data.message || "Failed to add member");
        return;
      }

      const invitationSent = data.email_sent === true;
      if (onSuccess) onSuccess({ id: data.member_id, invitationSent });
      else setSuccess(invitationSent ? "Member added and invitation emailed." : "Member added. The invitation email could not be sent.");
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : "Something went wrong");
    } finally {
      setLoading(false);
    }
  };

  if (!isOpen) return null;

  return (
    <div
      className="fixed inset-0 z-[999999] flex items-center justify-center bg-black/40 p-4"
      onClick={() => { if (!loading) onClose(); }}
    >
      <div
        role="dialog"
        aria-modal="true"
        aria-label="Add team member"
        className="w-full max-w-[980px] rounded-2xl border border-gray-200 bg-white shadow-theme-lg dark:border-gray-800 dark:bg-gray-dark"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="max-h-[90vh] overflow-y-auto p-6">
          {requiredCountryCode && <h2 className="mb-4 text-lg font-semibold text-slate-900 dark:text-white">Add team member</h2>}
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
            <div>
              <label className="text-sm text-gray-700 dark:text-gray-200">
                Name <span className="text-red-500">*</span>
              </label>

              <input
                className="mt-1 w-full rounded-md border border-gray-200 bg-white px-3 py-2 text-sm dark:border-gray-800 dark:bg-gray-dark"
                placeholder="Member Name"
                value={name}
                onChange={(e) => setName(e.target.value)}
              />
            </div>

            <div>
              <label className="text-sm text-gray-700 dark:text-gray-200">
                Email Address <span className="text-red-500">*</span>
              </label>

              <input
                className="mt-1 w-full rounded-md border border-gray-200 bg-white px-3 py-2 text-sm dark:border-gray-800 dark:bg-gray-dark"
                placeholder="member@company.com"
                value={email}
                onChange={(e) => setEmail(e.target.value)}
              />

              {ownerEmail && email.trim().toLowerCase() === ownerEmail && (
                <p className="mt-1 text-xs text-red-600">
                  You cannot add yourself as a member.
                </p>
              )}
            </div>

            <div>
              <label className="text-sm text-gray-700 dark:text-gray-200">
                Role
              </label>

              <select
                className="mt-1 w-full rounded-md border border-gray-200 bg-white px-3 py-2 text-sm dark:border-gray-800 dark:bg-gray-dark"
                value={role}
                onChange={(e) => setRole(e.target.value as RoleOption)}
              >
                {ROLE_OPTIONS.map((r) => (
                  <option key={r.value} value={r.value}>
                    {r.label}
                  </option>
                ))}
              </select>
            </div>

            <div className="md:col-span-2">
              <label className="text-sm text-gray-700 dark:text-gray-200">
                Country & Section Access{" "}
                <span className="text-red-500">*</span>
              </label>

              {availableCountryOptions.length === 0 ? (
                <div className="mt-2 rounded-lg border border-yellow-200 bg-yellow-50 px-3 py-3 text-sm text-yellow-800">
                  No connected countries found. Please connect/integrate a
                  marketplace before adding a team member.
                </div>
              ) : (
                <div className="mt-2 overflow-x-auto rounded-2xl border border-gray-200">
                  <div className="min-w-[760px]">
                    <div className="grid grid-cols-[180px_repeat(4,minmax(140px,1fr))] bg-gray-50 text-xs font-semibold text-gray-600">
                      <div className="border-r border-gray-200 px-3 py-3">
                        Country
                      </div>

                      {MODULE_OPTIONS.map((module) => (
                        <div
                          key={module}
                          className="border-r border-gray-200 px-3 py-3 text-center last:border-r-0"
                        >
                          {formatLabel(module)}
                        </div>
                      ))}
                    </div>

                    {availableCountryOptions.map((countryOption) => {
                      const countryCode = countryOption.value;
                      const enabled = !!countryAccess[countryCode];
                      const selectedModulesForCountry =
                        countryAccess[countryCode] || [];

                      return (
                        <div
                          key={countryCode}
                          className="grid grid-cols-[180px_repeat(4,minmax(140px,1fr))] border-t border-gray-200 bg-white text-sm"
                        >
                          <div className="flex items-center gap-2 border-r border-gray-200 px-3 py-3">
                            <input
                              type="checkbox"
                              aria-label={`${countryOption.label} access`}
                              checked={enabled}
                              disabled={countryCode === requiredCountryCode}
                              onChange={() => toggleCountry(countryCode)}
                              className="h-4 w-4"
                            />

                            <div>
                              <div className="font-medium text-gray-900">
                                {countryOption.label}
                              </div>

                              {/* <div className="text-[11px] text-gray-500">
                                {COUNTRY_TO_MARKETPLACES[countryCode]?.join(
                                  ", "
                                )}
                              </div> */}
                            </div>
                          </div>

                          {MODULE_OPTIONS.map((module) => {
                            const checked =
                              selectedModulesForCountry.includes(module);

                            return (
                              <div
                                key={`${countryCode}-${module}`}
                                className="flex items-center justify-center border-r border-gray-200 px-3 py-3 last:border-r-0"
                              >
                                <button
                                  type="button"
                                  aria-label={`${formatLabel(module)} for ${countryOption.label}`}
                                  aria-pressed={checked}
                                  disabled={!enabled}
                                  onClick={() =>
                                    toggleCountryModule(countryCode, module)
                                  }
                                  className={`flex h-7 w-7 items-center justify-center rounded-md border text-xs transition ${
                                    checked
                                      ? "border-green-500 bg-green-500 text-white"
                                      : enabled
                                        ? "border-gray-300 bg-white text-transparent hover:bg-gray-50"
                                        : "cursor-not-allowed border-gray-200 bg-gray-100 text-transparent opacity-60"
                                  }`}
                                >
                                  ✓
                                </button>
                              </div>
                            );
                          })}
                        </div>
                      );
                    })}
                  </div>
                </div>
              )}

              <p className="mt-2 text-xs text-gray-500">
                {requiredCountryCode ? `${requiredCountryCode} access is required to receive this action item.` : "Select one or more connected countries, then choose exactly which sections each country can access."}
              </p>
              {requiredCountryUnavailable && availableCountryOptions.length > 0 && (
                <p className="mt-1 text-xs text-amber-800 dark:text-amber-200">No connected {requiredCountryCode} marketplace was found.</p>
              )}
            </div>
          </div>

          {success && (
            <div className="mt-4 rounded-lg border border-green-200 bg-green-50 px-3 py-2 text-sm text-green-700">
              {success}
            </div>
          )}

          {error && <div className="mt-4 text-sm text-red-600">{error}</div>}

          <div className="mt-4 flex items-start gap-2 rounded-lg border border-yellow-100 bg-[#FDD36F4D] px-3 py-2 text-xs text-gray-700 dark:border-gray-800 dark:bg-white/5 dark:text-gray-200">
            <IoInformationCircleOutline className="text-charcoal-500 flex-shrink-0 text-base" />

            <span>
              Members can only view the sections you grant access to. A
              temporary password will be auto-generated and sent to the member
              email.
            </span>
          </div>

          <div className="mt-6 flex justify-end gap-3">
            <button
              type="button"
              onClick={onClose}
              disabled={loading}
              className="rounded-lg border border-gray-200 px-4 py-2 text-sm hover:bg-gray-50 dark:border-gray-800 dark:hover:bg-white/5"
            >
              {requiredCountryCode ? "Back to Send" : success ? "Close" : "Cancel"}
            </button>

            <button
              type="button"
              onClick={handleSave}
              disabled={!canSubmit}
              className="rounded-lg bg-blue-700 px-4 py-2 text-sm text-yellow-200 hover:bg-blue-600 disabled:cursor-not-allowed disabled:opacity-50"
            >
              {loading ? "Saving..." : "Save Info"}
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}
