import type { ReactNode } from "react";
import Link from "next/link";
import LandingFooter from "./LandingFooter";
import LandingNavbar from "./LandingNavbar";
import { dmSans, dmSerif } from "./marketingFonts";
import { containerClass, Eyebrow } from "./shared";

export default function PublicResourceLayout({
  title, description, breadcrumb, eyebrow, actions, preview, children,
}: {
  title: string;
  description: ReactNode;
  breadcrumb: string;
  eyebrow?: string;
  actions?: ReactNode;
  preview?: ReactNode;
  children: ReactNode;
}) {
  return (
    <div className={`${dmSans.variable} ${dmSerif.variable} flex min-h-screen flex-col bg-[#FAFAF7] font-(--font-dm-sans) text-[#273140]`}>
      <LandingNavbar sectionBase="/" />
      <main className="flex-1 pt-[76px] lg:pt-[60px] min-[1700px]:pt-[76px]">
        <section aria-labelledby="public-resource-title" className="border-b border-[#37455F]/10 bg-[radial-gradient(ellipse_at_top_left,#E2F0E8,transparent_58%),radial-gradient(ellipse_at_bottom_right,#F8EDD7,transparent_52%),linear-gradient(180deg,#FAFAF7,#F5F1E9)]">
          <div className={`${containerClass} pb-9 pt-6 sm:pb-12 sm:pt-8 lg:pb-14`}>
            <nav aria-label="Breadcrumb" className="mb-6 flex flex-wrap items-center gap-x-2 gap-y-1 text-sm text-[#50627A] sm:mb-8">
              <Link href="/" className="hover:text-[#087D68] hover:underline">Home</Link>
              <span aria-hidden="true">/</span>
              <span aria-current="page">{breadcrumb}</span>
            </nav>
            <div className={preview ? "grid items-center gap-8 lg:grid-cols-[minmax(0,0.95fr)_minmax(0,1.05fr)] lg:gap-10 2xl:gap-14" : ""}>
              <div className="min-w-0">
                {eyebrow && <Eyebrow>{eyebrow}</Eyebrow>}
                <h1 id="public-resource-title" className={`${eyebrow ? "mt-4 " : ""}max-w-[24ch] font-[var(--font-dm-serif)] text-[clamp(2.45rem,4.1vw,4.25rem)] leading-[1.04] tracking-[-0.04em] text-[#25334B]`}>
                  {title}
                </h1>
                <p className="mt-4 max-w-[66ch] text-base leading-7 text-[#47566B] sm:text-lg sm:leading-8">{description}</p>
                {actions && <div className="mt-6 flex flex-wrap gap-3">{actions}</div>}
              </div>
              {preview}
            </div>
          </div>
        </section>
        <div className={`${containerClass} py-8 sm:py-11 lg:py-14`}>{children}</div>
      </main>
      <LandingFooter sectionBase="/" />
    </div>
  );
}
