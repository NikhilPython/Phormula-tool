import type { Metadata } from "next";
import Image from "next/image";
import Link from "next/link";
import LandingGetStartedLink from "@/components/landing-page/LandingGetStartedLink";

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
    <main className="min-h-screen bg-[#FAFAF7] text-[#273140]">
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

      <header className="border-b border-[#37455F]/10 bg-white/80">
        <div className="mx-auto flex max-w-6xl items-center justify-between px-5 py-4 sm:px-8">
          <Link href="/" aria-label="Phormula home">
            <Image
              src="/images/logo/Logo_Phormula.png"
              alt="Phormula"
              width={162}
              height={44}
              priority
            />
          </Link>
          <nav aria-label="Main navigation" className="flex items-center gap-5 text-sm font-semibold">
            <Link href="/#features" className="text-[#5A6272] hover:text-[#4A8A74]">
              Features
            </Link>
            <LandingGetStartedLink
              className="rounded-lg bg-[#5EA68E] px-4 py-2.5 text-white hover:bg-[#4A8A74]"
            />
          </nav>
        </div>
      </header>

      <div className="mx-auto max-w-6xl px-5 py-14 sm:px-8 sm:py-20">
        <nav aria-label="Breadcrumb" className="mb-8 text-sm text-[#68748A]">
          <Link href="/" className="hover:text-[#4A8A74]">
            Home
          </Link>
          <span aria-hidden="true" className="px-2">/</span>
          <span aria-current="page">Amazon SKU Profitability</span>
        </nav>

        <section aria-labelledby="page-title" className="max-w-3xl">
          <p className="text-xs font-extrabold uppercase tracking-[0.14em] text-[#4A8A74]">
            Financial reporting for Amazon sellers
          </p>
          <h1 id="page-title" className="mt-4 text-4xl font-bold tracking-tight text-[#37455F] sm:text-5xl">
            Understand profitability at the SKU level
          </h1>
          <p className="mt-6 text-lg leading-8 text-[#5A6272]">
            Phormula brings SKU-level sales, costs, marketplace fees, advertising spend,
            and contribution margins into one financial view. Review product performance
            without piecing figures together from separate reports.
          </p>
          <div className="mt-8 flex flex-wrap gap-3">
            <Link
              href="/#demo"
              className="rounded-lg bg-[#37455F] px-5 py-3 font-bold text-white hover:bg-[#263653]"
            >
              Book a demo
            </Link>
            <LandingGetStartedLink
              className="rounded-lg border border-[#37455F]/20 bg-white px-5 py-3 font-bold text-[#37455F] hover:border-[#5EA68E]"
            />
          </div>
        </section>

        <figure className="mt-12 overflow-hidden rounded-2xl border border-[#37455F]/10 bg-white shadow-sm">
          <Image
            src="/hero/pl-breakdown.png"
            alt="Demo Store product-wise breakdown showing Amazon product rows with sales, marketplace fees, CM1 profit, advertising spend, ACoS, and CM2 profit."
            width={1117}
            height={545}
            className="h-auto w-full"
          />
          <figcaption className="border-t border-[#37455F]/10 px-4 py-3 text-sm text-[#68748A] sm:px-6">
            Example product-wise P&amp;L view from the Demo Store. Rows and values vary with the data available for each account.
          </figcaption>
        </figure>

        <section aria-labelledby="how-it-works-title" className="mt-16 sm:mt-24">
          <div className="max-w-2xl">
            <h2 id="how-it-works-title" className="text-2xl font-bold text-[#37455F] sm:text-3xl">
              How to review SKU profitability
            </h2>
            <p className="mt-4 leading-7 text-[#5A6272]">
              Use the product-wise P&amp;L breakdown to compare each product’s sales,
              costs, and contribution metrics in one view.
            </p>
          </div>

          <ol className="mt-8 grid gap-4 md:grid-cols-3">
            <li className="rounded-2xl border border-[#37455F]/10 bg-white p-6 shadow-sm">
              <h3 className="text-lg font-bold text-[#37455F]">1. Find the product row</h3>
              <p className="mt-3 leading-7 text-[#68748A]">
                Start with the product name, units sold, average selling price, and net sales.
              </p>
            </li>
            <li className="rounded-2xl border border-[#37455F]/10 bg-white p-6 shadow-sm">
              <h3 className="text-lg font-bold text-[#37455F]">2. Compare its cost lines</h3>
              <p className="mt-3 leading-7 text-[#68748A]">
                Review promotions, cost of goods, marketplace fees, other transactions,
                and advertising spend alongside sales.
              </p>
            </li>
            <li className="rounded-2xl border border-[#37455F]/10 bg-white p-6 shadow-sm">
              <h3 className="text-lg font-bold text-[#37455F]">3. Review contribution</h3>
              <p className="mt-3 leading-7 text-[#68748A]">
                Compare CM1 profit, ACoS, and CM2 profit to understand the contribution
                figures shown for that product.
              </p>
            </li>
          </ol>
        </section>

        <section aria-labelledby="drivers-title" className="mt-16 sm:mt-24">
          <div className="max-w-2xl">
            <h2 id="drivers-title" className="text-2xl font-bold text-[#37455F] sm:text-3xl">
              Review the drivers behind each product’s result
            </h2>
            <p className="mt-4 leading-7 text-[#5A6272]">
              A SKU-level view helps put the main revenue and cost lines next to each
              other, so you can see what to investigate across your catalogue.
            </p>
          </div>

          <div className="mt-8 grid gap-4 md:grid-cols-3">
            {profitabilityDrivers.map((driver) => (
              <article
                key={driver.title}
                className="rounded-2xl border border-[#37455F]/10 bg-white p-6 shadow-sm"
              >
                <h3 className="text-lg font-bold text-[#37455F]">{driver.title}</h3>
                <p className="mt-3 leading-7 text-[#68748A]">{driver.description}</p>
              </article>
            ))}
          </div>
        </section>

        <section id="faqs" aria-labelledby="faq-title" className="mt-16 sm:mt-24">
          <div className="max-w-2xl">
            <h2 id="faq-title" className="text-2xl font-bold text-[#37455F] sm:text-3xl">
              Questions about SKU profitability
            </h2>
          </div>

          <div className="mt-8 grid gap-4 md:grid-cols-2">
            {profitabilityFaqs.map((faq) => (
              <article
                key={faq.question}
                className="rounded-2xl border border-[#37455F]/10 bg-white p-6 shadow-sm"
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

        <section className="mt-16 rounded-2xl bg-[#37455F] px-6 py-9 text-white sm:mt-24 sm:px-10 sm:py-12">
          <h2 className="text-2xl font-bold sm:text-3xl">Bring product and financial performance together</h2>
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
    </main>
  );
}
