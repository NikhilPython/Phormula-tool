import Image from "next/image";
import Link from "next/link";
import { FiArrowRight } from "react-icons/fi";

const resources = {
  simulator: {
    name: "What-If Simulator",
    title: "See how your next move changes profit",
    description: "Change units, price or target TACoS to project sales, ad budget and contribution margin.",
    href: "/amazon-what-if-simulator",
    action: "Try the simulator",
    panel: "border-[#BDDBCF] border-l-[#5EA68E] bg-[#EFF7F2]",
    spacing: "pt-10 sm:pt-14",
  },
  sku: {
    name: "Amazon SKU Profitability",
    title: "Find the products that drive your profit",
    description: "Compare sales, costs and contribution margin by SKU to see what each product adds to your business.",
    href: "/amazon-sku-profitability",
    action: "Explore SKU profitability",
    panel: "border-[#CFDCE7] border-l-[#6E9AB5] bg-[#F0F5F8]",
    spacing: "pb-7 sm:pb-10",
    image: "/hero/pl-breakdown.png",
    imageAlt: "Phormula’s SKU-level profit and loss breakdown",
  },
  fba: {
    name: "Amazon FBA Fee Reconciliation",
    title: "Check what Amazon charged for fulfillment",
    description: "Compare charged and applicable FBA fees, then calculate the difference and percentage variance.",
    href: "/amazon-fba-fee-reconciliation",
    action: "Review FBA fees",
    panel: "border-[#E5D9C4] border-l-[#C6A85C] bg-[#F9F5EB]",
    spacing: "pb-10 sm:pb-14",
    image: "/hero/fee.png",
    imageAlt: "Phormula’s Amazon fee reconciliation view",
  },
} as const;

export default function LandingResourceCard({ resource }: { resource: keyof typeof resources }) {
  const { name, title, description, href, action, panel, spacing } = resources[resource];
  const item = resources[resource];
  const titleId = `landing-resource-${resource}`;

  return (
    <section aria-labelledby={titleId} className={`px-4 sm:px-6 ${spacing}`}>
      <div className={`mx-auto grid w-full max-w-[1180px] items-center gap-5 rounded-2xl border border-l-4 px-5 py-6 shadow-[0_12px_30px_rgba(55,69,95,0.06)] sm:px-7 sm:py-7 md:grid-cols-[minmax(0,1.35fr)_minmax(0,1fr)] md:gap-8 lg:px-9 ${panel}`}>
        <div className="min-w-0">
          <p className="mb-2 text-xs font-extrabold tracking-wide text-[#087D68] sm:text-sm">{name}</p>
          <h2 id={titleId} className="max-w-[27ch] font-[var(--font-dm-serif)] text-[26px] leading-[1.12] tracking-tight text-[#2F3E5B] sm:text-[32px] lg:text-[36px]">
            {title}
          </h2>
          <p className="mt-3 max-w-[54ch] text-sm leading-6 text-[#50627A] sm:text-base">{description}</p>
          <Link href={href} className="mt-4 inline-flex min-h-10 items-center gap-2 rounded-xl bg-[#087D68] px-4 py-2 text-sm font-bold text-white transition hover:bg-[#066857] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[#087D68]">
            {action}
            <FiArrowRight aria-hidden="true" className="size-4 shrink-0" />
          </Link>
        </div>
        {"image" in item ? (
          <div className="relative hidden aspect-[2.25] overflow-hidden rounded-xl border border-white/90 bg-white shadow-sm md:block">
            <Image src={item.image} alt={item.imageAlt} fill sizes="(min-width: 1280px) 460px, (min-width: 768px) 38vw, 0px" className="object-cover object-top" />
          </div>
        ) : (
          <div className="hidden space-y-3 rounded-xl border border-[#CFE5DA] bg-white/85 p-4 shadow-sm md:block lg:p-5">
            <ul className="grid grid-cols-3 gap-2 text-xs font-semibold text-[#37455F]">
              <li className="rounded-lg border border-t-2 border-slate-200 border-t-[#FDD36F] bg-white px-2.5 py-3">Units</li>
              <li className="rounded-lg border border-t-2 border-slate-200 border-t-[#B75A5A] bg-white px-2.5 py-3">Price (ASP)</li>
              <li className="rounded-lg border border-t-2 border-slate-200 border-t-[#3A8EA4] bg-white px-2.5 py-3">Target TACoS</li>
            </ul>
            <div className="flex items-center gap-2 rounded-lg bg-[#E7F3EB] px-3 py-2.5 text-sm font-semibold text-[#285A49]">
              <FiArrowRight aria-hidden="true" className="size-4 shrink-0" />
              Projected CM1 and CM2
            </div>
          </div>
        )}
      </div>
    </section>
  );
}
