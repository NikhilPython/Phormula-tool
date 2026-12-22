import "./globals.css";
import { Lato, Geist } from "next/font/google";
import { SidebarProvider } from "@/context/SidebarContext";
import { ThemeProvider } from "@/context/ThemeContext";
import Providers from "./providers";
import { Toaster } from "sonner";
import { PlatformProvider } from "@/components/context/PlatformContext";
import MemberRouteGuard from "@/components/auth/MemberRouteGuard";
import CurrentMonthRouteGuard from "@/components/common/CurrentMonthRouteGuard";
import Global401Interceptor from "@/components/auth/Global401Interceptor";
import { Metadata } from "next";
import { cn } from "@/lib/utils";
import GlobalRefreshToast from "@/components/common/GlobalRefreshToast";

const geist = Geist({
  subsets: ["latin"],
  variable: "--font-sans",
});

export const metadata: Metadata = {
  metadataBase: new URL("https://phormula.ai"),
  title: {
    default: "Phormula",
    template: "%s | Phormula",
  },
  description:
    "Phormula helps D2C and Amazon sellers understand sales, costs, profitability, cash flow, advertising, and inventory in one workspace.",
  icons: {
    icon: "/favicon.ico",
  },
};

const lato = Lato({
  subsets: ["latin"],
  weight: ["300", "400", "700", "900"],
  variable: "--font-lato",
});

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className={lato.variable}>
      <body className="font-lato dark:bg-gray-900">
        <Providers>
          <Global401Interceptor />

          <GlobalRefreshToast />

          <ThemeProvider>
            <SidebarProvider>
              <PlatformProvider>
                <MemberRouteGuard>
                  <CurrentMonthRouteGuard />
                  {children}
                </MemberRouteGuard>
              </PlatformProvider>
            </SidebarProvider>
          </ThemeProvider>
        </Providers>

        <Toaster
          position="top-right"
          richColors
          closeButton
        />
      </body>
    </html>
  );
}
