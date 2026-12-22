import type { Metadata } from "next";
import Link from "next/link";
import PublicResourceLayout from "@/components/landing-page/PublicResourceLayout";
import PublicWhatIfSimulator from "@/components/landing-page/PublicWhatIfSimulator";
import { resourceHeadingClass, resourcePanelClass } from "@/components/landing-page/shared";

const path = "/amazon-what-if-simulator";
const title = "Amazon What-If Simulator";
const description = "Model Amazon sales, ad budget and contribution margin by changing units, average selling price, target TACoS and costs.";

export const metadata: Metadata = {
  title,
  description,
  alternates: { canonical: path },
  openGraph: { type: "website", url: path, siteName: "Phormula", title, description },
};

const definitions = [
  { term: "ASP (average selling price)", definition: "Average net sales per unit. The simulator multiplies ASP by projected units to estimate sales." },
  { term: "TACoS (total advertising cost of sales)", definition: "Ad spend divided by total net sales, including organic sales, expressed as a percentage. A target TACoS sets the scenario’s ads budget by multiplying projected sales by your target percentage." },
  { term: "CM1 (contribution margin 1)", definition: "In this simulator, CM1 is projected sales less the Amazon fees, net taxes and adjustments entered in Cost assumptions." },
  { term: "CM2 (contribution margin 2)", definition: "In this simulator, CM2 is projected CM1 less the ads budget and any additional expense you enter. CM2 margin is projected CM2 divided by projected sales, expressed as a percentage." },
];

export default function AmazonWhatIfSimulatorPage() {
  return (
    <PublicResourceLayout title={title} description={description} breadcrumb="What-If Simulator" eyebrow="Scenario planning">
      <PublicWhatIfSimulator />
      <section aria-labelledby="scenario-metric-definitions" className="mt-10 sm:mt-14">
        <h2 id="scenario-metric-definitions" className={resourceHeadingClass}>What do ASP, TACoS, CM1 and CM2 mean?</h2>
        <dl className="mt-5 grid gap-4 text-sm leading-6 text-[#50627A] sm:grid-cols-2">
          {definitions.map(({ term, definition }) => (
            <div key={term} className={resourcePanelClass}>
              <dt className="text-base font-bold text-[#25334B]">{term}</dt>
              <dd className="mt-2">{definition}</dd>
            </div>
          ))}
        </dl>
        <p className="mt-4 text-sm leading-6 text-[#50627A]">
          The public simulator starts with blank inputs and uses the assumptions you enter for a single marketplace and reporting period.
        </p>
      </section>
      <nav aria-label="Related resources" className="mt-8 flex flex-wrap gap-x-6 gap-y-2 border-t border-[#DAE7E2] pt-5 text-sm font-semibold text-[#087D68]">
        <Link href="/amazon-sku-profitability" className="hover:underline">Amazon SKU profitability</Link>
        <Link href="/amazon-fba-fee-reconciliation" className="hover:underline">Amazon FBA fee reconciliation</Link>
      </nav>
    </PublicResourceLayout>
  );
}
