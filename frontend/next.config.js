/** @type {import('next').NextConfig} */
const nextConfig = {
  // This project lives under the home directory; pin the Turbopack root
  // to the project itself so dev/build never resolve files from $HOME.
  turbopack: {
    root: __dirname,
  },
};

module.exports = nextConfig;
