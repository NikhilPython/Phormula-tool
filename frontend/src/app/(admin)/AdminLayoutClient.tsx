"use client";

import AuthGuard from "@/components/auth/AuthGuard";
import { NotificationProvider } from "@/components/context/NotificationContext";
import { TeamAssignmentsProvider } from "@/components/context/TeamAssignmentsContext";
import TeamAssignmentDetails from "@/components/dashboard/TeamAssignmentDetails";
import { useSidebar } from "@/context/SidebarContext";
import AppHeader from "@/layout/AppHeader";
import AppSidebar from "@/layout/AppSidebar";
import Backdrop from "@/layout/Backdrop";
import React, { useEffect } from "react";
import { useParams, usePathname } from "next/navigation";
import ChatbotWidget from "@/components/chatbot/ChatbotWidget";
// import PreviewModeNotice from "@/components/amazon/PreviewModeNotice";
import { useGetUserDataQuery } from "@/lib/api/profileApi";
import { normalizeMemberCountryAccess } from "@/lib/memberCountryAccess";
import { useAppSelector } from "@/lib/hooks";
import { rememberLandingDashboard } from "@/lib/dashboard/landingDestination";
import AmazonAdsSuccessPopup from "@/components/amazon/AmazonAdsSuccessPopup";

export default function AdminLayoutClient({
  children,
}: {
  children: React.ReactNode;
}) {
  const { isExpanded, isHovered, isMobileOpen } = useSidebar();
  const { data: userData } = useGetUserDataQuery();
  const pathname = usePathname();
  const token = useAppSelector((state) => state.auth.token);

  useEffect(() => {
    rememberLandingDashboard(pathname, token);
  }, [pathname, token]);

  const currentParams = useParams() as {
    ranged?: string;
    countryName?: string;
    month?: string;
    year?: string;
  };

  const showExpanded = isExpanded || isHovered;

  const expandedMargin =
    "lg:ml-[clamp(155px,13vw,210px)] xl:ml-[clamp(180px,16vw,250px)]";
  const collapsedMargin = "lg:ml-[56px] sm:lg:ml-[64px] xl:ml-[72px]";

  const mainContentMargin = isMobileOpen
    ? "ml-0"
    : showExpanded
      ? expandedMargin
      : collapsedMargin;

  const isPreviewMode =
    currentParams.month === "NA" ||
    currentParams.year === "NA";
  const isChatbotPage = pathname === "/chatbot" || pathname?.startsWith("/chatbot/");
  const memberCountries = userData?.is_member
    ? Object.keys(normalizeMemberCountryAccess(userData.country_access, userData.countries, userData.modules)).map((country) => country.toLowerCase())
    : [];
  const notificationCountry = memberCountries.length && !memberCountries.includes(currentParams.countryName?.toLowerCase() ?? "")
    ? memberCountries[0]
    : currentParams.countryName;

  return (
    <AuthGuard>
      <TeamAssignmentsProvider>
      <NotificationProvider
        countryName={notificationCountry}
        month={currentParams.month}
        year={currentParams.year}
        homeCurrency={userData?.homeCurrency}
      >
        <div className="h-screen xl:flex bg-[#D9D9D933] overflow-hidden">
          <AppSidebar />
          <Backdrop />

          <div
            className={`flex-1 overflow-x-hidden transition-all duration-300 ease-in-out ${mainContentMargin}`}
          >
            <AppHeader />

            <div
              className={`flex flex-col h-[calc(100vh-64px)] ${
                isChatbotPage ? "overflow-hidden" : "overflow-y-auto"
              }`}
            >
              <div
                className={`p-3 sm:p-4 lg:p-3 xl:p-5 border-l border-t border-gray-200 ${
                  isChatbotPage ? "h-full min-h-0 overflow-hidden" : ""
                }`}
              >
                {children}
              </div>
            </div>
          </div>

          <ChatbotWidget
  hide={
    isPreviewMode ||
    currentParams.countryName?.toLowerCase() === "global"
  }
/>
          {/* <PreviewModeNotice /> */}
          <AmazonAdsSuccessPopup />
        </div>
      </NotificationProvider>
      <TeamAssignmentDetails />
      </TeamAssignmentsProvider>
    </AuthGuard>
  );
}
