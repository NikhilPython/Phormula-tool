import Image from "next/image";
import { containerClass } from "./shared";

const footerGroups = [
  {
    title: "Phormula",
    listClass: "sm:grid-cols-2 sm:gap-x-4",
    links: [
      { label: "Platform", href: "#platform" },
      { label: "Features", href: "#features" },
      { label: "Pricing", href: "#pricing" },
      { label: "FAQ", href: "#faq" },
      { label: "Contact", href: "#demo" },
    ],
  },
  {
    title: "Amazon tools",
    listClass: "",
    links: [
      { label: "Amazon SKU profitability", href: "/amazon-sku-profitability" },
      { label: "FBA Fee Reconciliation", href: "/amazon-fba-fee-reconciliation" },
      { label: "Amazon What-If Simulator", href: "/amazon-what-if-simulator" },
    ],
  },
] as const;

export default function LandingFooter({ sectionBase = "" }: { sectionBase?: "" | "/" } = {}) {
  return (
    <footer className="relative w-full shrink-0 overflow-hidden border-t border-white/10 bg-[#080B10]!">
      <div
        aria-hidden="true"
        className="pointer-events-none absolute inset-0 bg-[radial-gradient(ellipse_at_top,rgba(94,166,142,0.13),transparent_56%)]"
      />

      <div className={`${containerClass} relative pb-5 pt-8 sm:pb-6 sm:pt-10`}>
        <div className="grid items-start gap-7 md:grid-cols-[minmax(0,1fr)_minmax(0,2.5fr)] md:gap-12">
          <Image
            className="h-auto w-[142px] sm:w-[162px]"
            src="/images/logo/Logo_Phormula.png"
            alt="Phormula"
            width={162}
            height={36}
          />

          <nav aria-label="Footer navigation" className="grid min-w-0 grid-cols-1 gap-6 min-[360px]:grid-cols-[minmax(0,2fr)_minmax(0,3fr)] sm:grid-cols-2 lg:gap-12">
            {footerGroups.map(({ title, listClass, links }) => (
              <div key={title} className="min-w-0">
                <h2 className="mb-2 text-sm font-bold text-white">{title}</h2>
                <ul className={`grid gap-y-1 ${listClass}`}>
                  {links.map(({ label, href }) => (
                    <li key={href} className="min-w-0">
                      <a
                        href={href.startsWith("#") ? `${sectionBase}${href}` : href}
                        className="block w-fit rounded-sm py-1 text-sm font-medium leading-5 text-white/75 transition-colors hover:text-[#85D1B8] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[#85D1B8]"
                      >
                        {label}
                      </a>
                    </li>
                  ))}
                </ul>
              </div>
            ))}
          </nav>
        </div>

        <p className="mt-6 border-t border-white/10 pt-4 text-xs leading-5 text-white/60 sm:mt-8 sm:pt-5">
          © 2026 Phormula. All rights reserved.
        </p>
      </div>
    </footer>
  );
}
