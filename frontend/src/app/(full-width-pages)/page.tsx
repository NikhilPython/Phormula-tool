import { DM_Sans, DM_Serif_Display } from "next/font/google";
import type { Metadata } from "next";
import LandingPage from "./LandingPage";
import { landingFaqs } from "@/components/landing-page/landingFaqs";

const dmSans = DM_Sans({
  subsets: ["latin"],
  weight: ["300", "400", "500", "600", "700", "800"],
  variable: "--font-dm-sans",
});

const dmSerif = DM_Serif_Display({
  subsets: ["latin"],
  weight: ["400"],
  style: ["normal", "italic"],
  variable: "--font-dm-serif",
});

export const metadata: Metadata = {
  title: "AI Financial Intelligence for D2C & Amazon Sellers",
  description:
    "Phormula gives D2C and Amazon founders one AI-powered dashboard for profit, cash flow, inventory, ads, fees, and financial clarity.",
  alternates: {
    canonical: "/",
  },
  openGraph: {
    type: "website",
    url: "https://phormula.ai",
    siteName: "Phormula",
    title: "AI Financial Intelligence for D2C & Amazon Sellers",
    description:
      "Phormula gives D2C and Amazon founders one AI-powered dashboard for profit, cash flow, inventory, ads, fees, and financial clarity.",
  },
};

const siteStructuredData = {
  "@context": "https://schema.org",
  "@graph": [
    {
      "@type": "Organization",
      "@id": "https://phormula.ai/#organization",
      name: "Phormula",
      url: "https://phormula.ai",
      logo: {
        "@type": "ImageObject",
        url: "https://phormula.ai/images/logo/Logo_Phormula.png",
      },
    },
    {
      "@type": "WebSite",
      "@id": "https://phormula.ai/#website",
      url: "https://phormula.ai",
      name: "Phormula",
      publisher: { "@id": "https://phormula.ai/#organization" },
      inLanguage: "en",
    },
    {
      "@type": "SoftwareApplication",
      "@id": "https://phormula.ai/#software",
      name: "Phormula",
      url: "https://phormula.ai",
      applicationCategory: "BusinessApplication",
      operatingSystem: "Web",
      description:
        "Financial reporting and business intelligence for D2C and Amazon sellers, including profitability, cash flow, advertising, and inventory views.",
      publisher: { "@id": "https://phormula.ai/#organization" },
    },
    {
      "@type": "FAQPage",
      "@id": "https://phormula.ai/#faq",
      url: "https://phormula.ai/#faq",
      mainEntity: landingFaqs.map((faq) => ({
        "@type": "Question",
        name: faq.question,
        acceptedAnswer: {
          "@type": "Answer",
          text: faq.answer,
        },
      })),
    },
  ],
};

export default function Page() {
  return (
    <div className={`${dmSans.variable} ${dmSerif.variable}`}>
      <script
        type="application/ld+json"
        dangerouslySetInnerHTML={{
          __html: JSON.stringify(siteStructuredData).replace(/</g, "\\u003c"),
        }}
      />
      <LandingPage />
    </div>
  );
}
