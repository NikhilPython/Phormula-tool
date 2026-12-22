import type { Metadata } from "next";
import Link from "next/link";
import { FbaVarianceCalculator } from "@/components/landing-page/AmazonFeeCalculators";
import PublicResourceLayout from "@/components/landing-page/PublicResourceLayout";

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
    <PublicResourceLayout title={title} description={description} breadcrumb="FBA Fee Reconciliation">
      <div className="grid items-start gap-5 lg:grid-cols-[1.1fr_1fr]">
        <section aria-labelledby="fba-example" className="rounded-2xl border border-[#DAE7E2] bg-white p-5 shadow-sm sm:p-6">
          <h2 id="fba-example" className="text-xl font-semibold text-[#25334B]">Charged vs applicable fees</h2>
          <dl className="mt-4 space-y-3 text-sm leading-6 text-[#50627A]">
            <div><dt className="inline font-semibold text-[#273140]">Charged fee. </dt><dd className="inline">The FBA fulfillment amount in Amazon’s transaction report.</dd></div>
            <div><dt className="inline font-semibold text-[#273140]">Applicable fee. </dt><dd className="inline">The expected fulfillment fee for those same units, using the rate that applied to the SKU, marketplace and shipment date.</dd></div>
          </dl>
          <table className="mt-5 w-full text-left text-sm">
            <caption className="pb-2 text-left text-xs text-[#50627A]">Illustrative example for 100 fulfilled units</caption>
            <thead className="bg-[#F2F8F5] text-[#25334B]">
              <tr><th scope="col" className="px-2 py-2">Fee</th><th scope="col" className="px-2 py-2 text-right">Per unit</th><th scope="col" className="px-2 py-2 text-right">Total</th></tr>
            </thead>
            <tbody className="divide-y divide-slate-100 tabular-nums">
              <tr><th scope="row" className="px-2 py-2 font-medium">Applicable</th><td className="px-2 py-2 text-right">$3.00</td><td className="px-2 py-2 text-right">$300.00</td></tr>
              <tr><th scope="row" className="px-2 py-2 font-medium">Charged</th><td className="px-2 py-2 text-right">$3.30</td><td className="px-2 py-2 text-right">$330.00</td></tr>
              <tr><th scope="row" className="px-2 py-2 font-medium">Difference</th><td className="px-2 py-2 text-right">$0.30</td><td className="px-2 py-2 text-right font-semibold">$30.00</td></tr>
            </tbody>
          </table>
          <p className="mt-4 rounded-lg bg-[#F2F8F5] p-3 text-sm leading-6 text-[#37455F]">
            Variance = (charged fees − applicable fees) ÷ applicable fees × 100. In this example, Amazon charged <strong>10% above</strong> the applicable fee.
          </p>
        </section>
        <FbaVarianceCalculator />
      </div>

      <section aria-labelledby="fba-checklist" className="mt-9 max-w-3xl">
        <h2 id="fba-checklist" className="text-xl font-semibold text-[#25334B]">What to check when fees differ</h2>
        <ol className="mt-3 list-decimal space-y-2 pl-5 text-sm leading-6 text-[#50627A] sm:text-base">
          <li>Match the same SKU, marketplace, units and shipment dates on both sides.</li>
          <li>Check the rate and package dimensions that applied when each unit shipped. If the rate changed during the period, calculate the expected totals separately for each rate.</li>
          <li>Review any adjustments against the original charges. Keep storage and referral fees separate when comparing fulfillment fees.</li>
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
