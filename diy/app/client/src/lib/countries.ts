// ISO-2 country codes used by the payment data (origin_country / dest_country) -> the world-atlas numeric id
// (ISO 3166-1 numeric, as in countries-110m.json), a display name, and a label point [lon, lat] for arcs.
// Countries too small for the 110m atlas (Hong Kong, Singapore) still get an arc end and a dot.
export interface Country { num: string; name: string; at: [number, number] }

export const COUNTRIES: Record<string, Country> = {
  US: { num: '840', name: 'United States', at: [-98.5, 39.5] },
  CA: { num: '124', name: 'Canada', at: [-106, 56] },
  MX: { num: '484', name: 'Mexico', at: [-102, 23.6] },
  BR: { num: '076', name: 'Brazil', at: [-51.9, -10.3] },
  CO: { num: '170', name: 'Colombia', at: [-73, 4] },
  AR: { num: '032', name: 'Argentina', at: [-64, -34] },
  GB: { num: '826', name: 'United Kingdom', at: [-2, 54] },
  IE: { num: '372', name: 'Ireland', at: [-8.2, 53.2] },
  FR: { num: '250', name: 'France', at: [2.4, 46.6] },
  DE: { num: '276', name: 'Germany', at: [10.4, 51.1] },
  NL: { num: '528', name: 'Netherlands', at: [5.3, 52.1] },
  ES: { num: '724', name: 'Spain', at: [-3.7, 40.2] },
  IT: { num: '380', name: 'Italy', at: [12.6, 42.8] },
  CH: { num: '756', name: 'Switzerland', at: [8.2, 46.8] },
  SE: { num: '752', name: 'Sweden', at: [16, 62] },
  PL: { num: '616', name: 'Poland', at: [19.1, 52] },
  LT: { num: '440', name: 'Lithuania', at: [23.9, 55.2] },
  RO: { num: '642', name: 'Romania', at: [25, 45.9] },
  UA: { num: '804', name: 'Ukraine', at: [31.2, 49] },
  TR: { num: '792', name: 'Turkey', at: [35.2, 39] },
  AE: { num: '784', name: 'United Arab Emirates', at: [54.3, 23.9] },
  NG: { num: '566', name: 'Nigeria', at: [8.1, 9.6] },
  ZA: { num: '710', name: 'South Africa', at: [24.7, -29] },
  IN: { num: '356', name: 'India', at: [79, 22] },
  CN: { num: '156', name: 'China', at: [104, 35.5] },
  HK: { num: '344', name: 'Hong Kong', at: [114.17, 22.3] },
  JP: { num: '392', name: 'Japan', at: [138, 36.5] },
  KR: { num: '410', name: 'South Korea', at: [127.9, 36.4] },
  PH: { num: '608', name: 'Philippines', at: [122.9, 12] },
  VN: { num: '704', name: 'Vietnam', at: [106.3, 16.2] },
  SG: { num: '702', name: 'Singapore', at: [103.8, 1.35] },
  ID: { num: '360', name: 'Indonesia', at: [113.9, -2.2] },
  AU: { num: '036', name: 'Australia', at: [134, -25.7] },
};

export const countryName = (iso2: string) => COUNTRIES[iso2]?.name ?? iso2;
