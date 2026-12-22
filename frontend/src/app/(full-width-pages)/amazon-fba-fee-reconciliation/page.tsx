import type { Metadata } from "next";
import Link from "next/link";
import { FbaVarianceCalculator } from "@/components/landing-page/AmazonFeeCalculators";
import PublicResourceLayout from "@/components/landing-page/PublicResourceLayout";
import { resourceHeadingClass, resourcePanelClass } from "@/components/landing-page/shared";

const path = "/amazon-fba-fee-reconciliation";
const title = "Amazon FBA Fee Reconciliation";
const description = "Compare the FBA fulfillment fees Amazon charged with the applicable fees. See a worked example and calculate the difference and percentage variance.";

export const metadata: Metadata = {
  title,
  description,
  alternates: { canonical: path },
  openGraph: { type: "website", url: path, siteName: "Phormula", title, description },
};

export default function AmazonFbaFeeReconciliationPage() {
  return (
    <PublicResourceLayout
      title={title}
      description={description}
      breadcrumb="FBA Fee Reconciliation"
      eyebrow="Expense reconciliation"
      actions={
        <Link href="#fba-variance-calculator" className="rounded-xl bg-[#37455F] px-5 py-3 text-sm font-bold text-[#F8EDCE] hover:bg-[#263653]">
          Use the fee calculator
        </Link>
      }
    >
      <div className="grid gap-5 lg:grid-cols-[minmax(0,1.08fr)_minmax(0,1fr)] lg:gap-7">
        <section aria-labelledby="fba-example" className={resourcePanelClass}>
          <h2 id="fba-example" className={resourceHeadingClass}>Charged vs applicable fees</h2>
          <dl className="mt-4 space-y-3 text-sm leading-6 text-[#50627A]">
            <div><dt className="inline font-semibold text-[#273140]">Charged fee. </dt><dd className="inline">The FBA fulfillment amount in Amazon’s transaction report.</dd></div>
            <div><dt className="inline font-semibold text-[#273140]">Applicable fee. </dt><dd className="inline">The expected fulfillment fee for those same units, using the rate that applied to the SKU, marketplace and shipment date.</dd></div>
          </dl>
          <div className="mt-5 overflow-hidden rounded-xl border border-[#DCE5E1]">
            <table className="w-full text-left text-sm">
              <caption className="px-3 py-2.5 text-left text-xs text-[#50627A]">Illustrative example for 100 fulfilled units</caption>
              <thead className="bg-[#37455F] text-white">
                <tr><th scope="col" className="px-3 py-2.5">Fee</th><th scope="col" className="px-3 py-2.5 text-right">Per unit</th><th scope="col" className="px-3 py-2.5 text-right">Total</th></tr>
              </thead>
              <tbody className="divide-y divide-[#E5EBE8] tabular-nums">
                <tr><th scope="row" className="px-3 py-2.5 font-medium">Applicable</th><td className="px-3 py-2.5 text-right">$3.00</td><td className="px-3 py-2.5 text-right">$300.00</td></tr>
                <tr><th scope="row" className="px-3 py-2.5 font-medium">Charged</th><td className="px-3 py-2.5 text-right">$3.30</td><td className="px-3 py-2.5 text-right">$330.00</td></tr>
                <tr className="bg-[#F0F7F3]"><th scope="row" className="px-3 py-2.5 font-semibold">Difference</th><td className="px-3 py-2.5 text-right">$0.30</td><td className="px-3 py-2.5 text-right font-semibold">$30.00</td></tr>
              </tbody>
            </table>
          </div>
          <p className="mt-4 rounded-lg border border-[#D6E8DC] bg-[#F2F8F5] p-3 text-sm leading-6 text-[#37455F]">
            Variance = (charged fees − applicable fees) ÷ applicable fees × 100. In this example, Amazon charged <strong>10% above</strong> the applicable fee.
          </p>
        </section>
        <FbaVarianceCalculator />
      </div>

      <section aria-labelledby="fba-checklist" className="mt-10 sm:mt-14">
        <h2 id="fba-checklist" className={resourceHeadingClass}>What to check when fees differ</h2>
        <ol className="mt-5 grid list-inside list-decimal gap-3 text-sm leading-6 text-[#50627A] md:grid-cols-3">
          <li className="rounded-xl border border-[#DCE5E1] bg-white p-4 marker:font-bold marker:text-[#087D68]">Match the same SKU, marketplace, units and shipment dates on both sides.</li>
          <li className="rounded-xl border border-[#DCE5E1] bg-white p-4 marker:font-bold marker:text-[#087D68]">Check the rate and package dimensions that applied when each unit shipped. If the rate changed during the period, calculate the expected totals separately for each rate.</li>
          <li className="rounded-xl border border-[#DCE5E1] bg-white p-4 marker:font-bold marker:text-[#087D68]">Review any adjustments against the original charges. Keep storage and referral fees separate when comparing fulfillment fees.</li>
        </ol>
        <p className="mt-4 text-sm text-[#50627A]">
          Amazon’s Fee Preview and Revenue Calculator can help you look up estimates.{" "}
          <a href="https://sell.amazon.com/pricing/estimate" target="_blank" rel="noopener noreferrer" className="font-semibold text-[#087D68] underline underline-offset-2">Amazon’s fee estimate guide</a>
        </p>
      </section>
      <nav aria-label="Related resources" className="mt-8 flex flex-wrap gap-x-6 gap-y-2 border-t border-[#DAE7E2] pt-5 text-sm font-semibold text-[#087D68]">
        <Link href="/amazon-sku-profitability" className="hover:underline">Amazon SKU profitability</Link>
        <Link href="/amazon-what-if-simulator" className="hover:underline">Amazon What-If Simulator</Link>
      </nav>
    </PublicResourceLayout>
  );
}
