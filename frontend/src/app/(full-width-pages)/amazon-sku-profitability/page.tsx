import type { Metadata } from "next";
import Image from "next/image";
import Link from "next/link";
import LandingGetStartedLink from "@/components/landing-page/LandingGetStartedLink";
import PublicResourceLayout from "@/components/landing-page/PublicResourceLayout";
import { resourceHeadingClass, resourcePanelClass } from "@/components/landing-page/shared";

export const metadata: Metadata = {
  title: "Amazon SKU Profitability",
  description:
    "Review SKU-level sales, costs, marketplace fees, advertising spend, and contribution margins in Phormula’s Amazon financial dashboard.",
  alternates: {
    canonical: "/amazon-sku-profitability",
  },
  openGraph: {
    type: "website",
    url: "/amazon-sku-profitability",
    siteName: "Phormula",
    title: "Amazon SKU Profitability | Phormula",
    description:
      "Review SKU-level sales, costs, marketplace fees, advertising spend, and contribution margins in Phormula’s Amazon financial dashboard.",
  },
};

const breadcrumbStructuredData = {
  "@context": "https://schema.org",
  "@type": "BreadcrumbList",
  itemListElement: [
    {
      "@type": "ListItem",
      position: 1,
      name: "Home",
      item: "https://phormula.ai",
    },
    {
      "@type": "ListItem",
      position: 2,
      name: "Amazon SKU Profitability",
      item: "https://phormula.ai/amazon-sku-profitability",
    },
  ],
};

const profitabilityDrivers = [
  {
    title: "Sales and units",
    description:
      "Review sales and unit performance alongside the products that generated them.",
  },
  {
    title: "Costs and marketplace fees",
    description:
      "See cost of goods and Amazon fee lines as part of the SKU-level financial view.",
  },
  {
    title: "Advertising and contribution margin",
    description:
      "Compare advertising spend with CM1 and CM2 to understand the cost lines behind contribution.",
  },
];

const profitabilityFaqs = [
  {
    question: "What does SKU-level profitability include?",
    answer:
      "Phormula’s Amazon reporting brings sales and units together with cost of goods, marketplace fees, advertising spend, and CM1/CM2 contribution metrics. The figures shown depend on the data available for your account.",
    href: "/#features",
    linkText: "Explore the reporting features",
  },
  {
    question: "Can I review advertising spend with product performance?",
    answer:
      "Yes. The product-level financial view includes advertising spend alongside sales and contribution metrics, so you can review those figures together.",
    href: "/#features",
    linkText: "See the feature overview",
  },
  {
    question: "Does Phormula also provide P&L and cash flow reporting?",
    answer:
      "Phormula includes separate P&L and cash flow reporting views alongside SKU-level product profitability.",
    href: "/#platform",
    linkText: "Explore the platform",
  },
  {
    question: "What should I check if a product’s margin looks wrong?",
    answer:
      "Review the sales and fee figures, configured cost of goods, advertising spend, and other cost lines available for that product. Missing or inaccurate source data can affect the displayed result.",
    href: "/#demo",
    linkText: "Discuss your reporting needs",
  },
];

const faqStructuredData = {
  "@context": "https://schema.org",
  "@type": "FAQPage",
  mainEntity: profitabilityFaqs.map((faq) => ({
    "@type": "Question",
    name: faq.question,
    acceptedAnswer: {
      "@type": "Answer",
      text: faq.answer,
    },
  })),
};

export default function AmazonSkuProfitabilityPage() {
  return (
    <PublicResourceLayout
      title="Understand profitability at the SKU level"
      description="Phormula brings SKU-level sales, costs, marketplace fees, advertising spend, and contribution margins into one financial view. Review product performance without piecing figures together from separate reports."
      breadcrumb="Amazon SKU Profitability"
      eyebrow="Financial reporting for Amazon sellers"
      actions={
        <>
          <Link href="/#demo" className="rounded-xl bg-[#37455F] px-5 py-3 text-sm font-bold text-[#F8EDCE] hover:bg-[#263653]">
            Book a demo
          </Link>
          <LandingGetStartedLink className="rounded-xl border border-[#37455F]/20 bg-white/80 px-5 py-3 text-sm font-bold text-[#37455F] hover:border-[#5EA68E]" />
        </>
      }
      preview={
        <figure className="min-w-0 overflow-hidden rounded-2xl border border-[#CBDAD6] bg-white shadow-[0_18px_50px_rgba(55,69,95,0.15)]">
          <div className="bg-[#37455F] px-4 py-3 text-xs font-semibold text-white sm:px-5 sm:text-sm">
            Product-wise P&amp;L
          </div>
          <Image
            src="/hero/pl-breakdown.png"
            alt="Demo Store product-wise breakdown showing Amazon product rows with sales, marketplace fees, CM1 profit, advertising spend, ACoS, and CM2 profit."
            width={1117}
            height={545}
            sizes="(min-width: 1024px) 50vw, 100vw"
            priority
            className="h-auto w-full"
          />
          <figcaption className="border-t border-[#37455F]/10 px-4 py-3 text-xs leading-5 text-[#50627A] sm:px-5 sm:text-sm">
            Example product-wise P&amp;L view from the Demo Store. Rows and values vary with the data available for each account.
          </figcaption>
        </figure>
      }
    >
      <script
        type="application/ld+json"
        dangerouslySetInnerHTML={{
          __html: JSON.stringify(breadcrumbStructuredData).replace(/</g, "\\u003c"),
        }}
      />
      <script
        type="application/ld+json"
        dangerouslySetInnerHTML={{
          __html: JSON.stringify(faqStructuredData).replace(/</g, "\\u003c"),
        }}
      />

      <div className="space-y-11 sm:space-y-14 lg:space-y-16">
        <section aria-labelledby="how-it-works-title">
          <div className="max-w-2xl">
            <h2 id="how-it-works-title" className={resourceHeadingClass}>
              How to review SKU profitability
            </h2>
            <p className="mt-4 leading-7 text-[#5A6272]">
              Use the product-wise P&amp;L breakdown to compare each product’s sales,
              costs, and contribution metrics in one view.
            </p>
          </div>

          <ol className="mt-6 grid gap-4 md:grid-cols-3">
            <li className={resourcePanelClass}>
              <h3 className="text-lg font-bold text-[#37455F]">1. Find the product row</h3>
              <p className="mt-3 leading-7 text-[#68748A]">
                Start with the product name, units sold, average selling price, and net sales.
              </p>
            </li>
            <li className={resourcePanelClass}>
              <h3 className="text-lg font-bold text-[#37455F]">2. Compare its cost lines</h3>
              <p className="mt-3 leading-7 text-[#68748A]">
                Review promotions, cost of goods, marketplace fees, other transactions,
                and advertising spend alongside sales.
              </p>
            </li>
            <li className={resourcePanelClass}>
              <h3 className="text-lg font-bold text-[#37455F]">3. Review contribution</h3>
              <p className="mt-3 leading-7 text-[#68748A]">
                Compare CM1 profit, ACoS, and CM2 profit to understand the contribution
                figures shown for that product.
              </p>
            </li>
          </ol>
        </section>

        <section aria-labelledby="drivers-title">
          <div className="max-w-2xl">
            <h2 id="drivers-title" className={resourceHeadingClass}>
              Review the drivers behind each product’s result
            </h2>
            <p className="mt-4 leading-7 text-[#5A6272]">
              A SKU-level view helps put the main revenue and cost lines next to each
              other, so you can see what to investigate across your catalogue.
            </p>
          </div>

          <div className="mt-6 grid gap-4 md:grid-cols-3">
            {profitabilityDrivers.map((driver) => (
              <article
                key={driver.title}
                className={resourcePanelClass}
              >
                <h3 className="text-lg font-bold text-[#37455F]">{driver.title}</h3>
                <p className="mt-3 leading-7 text-[#68748A]">{driver.description}</p>
              </article>
            ))}
          </div>
        </section>

        <section id="faqs" aria-labelledby="faq-title">
          <div className="max-w-2xl">
            <h2 id="faq-title" className={resourceHeadingClass}>
              Questions about SKU profitability
            </h2>
          </div>

          <div className="mt-6 grid gap-4 md:grid-cols-2">
            {profitabilityFaqs.map((faq) => (
              <article
                key={faq.question}
                className={resourcePanelClass}
              >
                <h3 className="text-lg font-bold text-[#37455F]">{faq.question}</h3>
                <p className="mt-3 leading-7 text-[#68748A]">{faq.answer}</p>
                <Link
                  href={faq.href}
                  className="mt-4 inline-flex font-semibold text-[#4A8A74] hover:underline"
                >
                  {faq.linkText}
                </Link>
              </article>
            ))}
          </div>
        </section>

        <section className="rounded-2xl bg-[linear-gradient(135deg,#37455F,#273F3E)] px-6 py-9 text-white sm:px-10 sm:py-12">
          <h2 className="font-[var(--font-dm-serif)] text-[clamp(1.7rem,2.4vw,2.35rem)] leading-tight">Bring product and financial performance together</h2>
          <p className="mt-4 max-w-2xl leading-7 text-white/75">
            Explore Phormula’s reporting views for product profitability, P&amp;L,
            cash flow, advertising, and inventory.
          </p>
          <Link
            href="/#platform"
            className="mt-6 inline-flex rounded-lg bg-[#F8EDCE] px-5 py-3 font-bold text-[#37455F] hover:bg-white"
          >
            Explore the platform
          </Link>
        </section>
      </div>
    </PublicResourceLayout>
  );
}
