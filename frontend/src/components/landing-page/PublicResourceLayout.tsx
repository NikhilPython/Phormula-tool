import type { ReactNode } from "react";
import Image from "next/image";
import Link from "next/link";
import LandingGetStartedLink from "./LandingGetStartedLink";

export default function PublicResourceLayout({
  title, description, breadcrumb, children,
}: {
  title: string;
  description: string;
  breadcrumb: string;
  children: ReactNode;
}) {
  return (
    <div className="min-h-screen bg-[#FAFAF7] text-[#273140]">
      <header className="border-b border-[#37455F]/10 bg-white">
        <div className="mx-auto flex max-w-6xl items-center justify-between gap-4 px-5 py-4 sm:px-8">
          <Link href="/" aria-label="Phormula home">
            <Image src="/images/logo/Logo_Phormula.png" alt="Phormula" width={162} height={44} className="h-auto w-32 sm:w-40" />
          </Link>
          <LandingGetStartedLink className="shrink-0 rounded-lg bg-[#087D68] px-4 py-2.5 text-sm font-semibold text-white hover:bg-[#066857]" />
        </div>
      </header>
      <main className="mx-auto max-w-6xl px-5 pb-16 pt-9 sm:px-8 sm:pt-12">
        <nav aria-label="Breadcrumb" className="mb-7 flex flex-wrap gap-2 text-sm text-[#68748A]">
          <Link href="/" className="hover:text-[#087D68]">Home</Link>
          <span aria-hidden="true">/</span>
          <span aria-current="page">{breadcrumb}</span>
        </nav>
        <h1 className="max-w-4xl text-3xl font-bold tracking-tight text-[#25334B] sm:text-5xl">{title}</h1>
        <p className="mb-8 mt-4 max-w-3xl text-base leading-7 text-[#50627A] sm:mb-10 sm:text-lg">{description}</p>
        {children}
      </main>
    </div>
  );
}
