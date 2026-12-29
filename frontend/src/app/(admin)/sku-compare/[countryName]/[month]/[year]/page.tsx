import { redirect } from "next/navigation";

type Params = { countryName: string; month: string; year: string };

export default async function Page({ params }: { params: Promise<Params> }) {
  const { countryName, month, year } = await params;
  redirect(`/pnl-dashboard/yearly/${encodeURIComponent(countryName)}/${encodeURIComponent(month)}/${encodeURIComponent(year)}#skuwise-profit`);
}