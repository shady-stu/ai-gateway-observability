import "./globals.css";

export const metadata = {
  title: "AI Gateway Observability",
  description:
    "Live demo of the AI gateway observability pipeline: producer → Kafka → Spark Structured Streaming → MongoDB Atlas.",
  icons: {
    icon: "/icon.svg",
  },
  manifest: "/manifest.webmanifest",
};

export default function RootLayout({ children }) {
  return (
    <html lang="en">
      <body>
        <a href="#main-content" className="skip-link">
          Skip to main content
        </a>
        {children}
      </body>
    </html>
  );
}
