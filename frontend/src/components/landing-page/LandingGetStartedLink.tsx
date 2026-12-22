"use client";

import { useEffect, useState } from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useAppSelector } from "@/lib/hooks";
import { getLandingDestination } from "@/lib/dashboard/landingDestination";

export default function LandingGetStartedLink({ className, onClick }: { className: string; onClick?: () => void }) {
  const token = useAppSelector((state) => state.auth.token);
  const router = useRouter();
  const [href, setHref] = useState("/signin");

  useEffect(() => {
    setHref(getLandingDestination(token));
  }, [token]);

  return (
    <Link
      href={href}
      className={className}
      onClick={(event) => {
        onClick?.();
        if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
        const destination = getLandingDestination(token);
        if (destination === href) return;
        event.preventDefault();
        router.push(destination);
      }}
    >
      Get started
    </Link>
  );
}
