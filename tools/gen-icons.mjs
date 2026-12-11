// Genera los iconos de la aplicación de forma procedural (PNG + ICO) con funciones de
// distancia firmada y sobremuestreo. No usa dependencias externas: solo el runtime de Node.
// Uso: node tools/gen-icons.mjs
import { deflateSync, crc32 } from 'node:zlib';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const outDir = join(here, '..', 'src-tauri', 'icons');

// ---------------------------------------------------------------------------
// Codificadores de imagen
// ---------------------------------------------------------------------------

function pngChunk(type, data) {
  const length = Buffer.alloc(4);
  length.writeUInt32BE(data.length, 0);
  const typed = Buffer.concat([Buffer.from(type, 'ascii'), data]);
  const crc = Buffer.alloc(4);
  crc.writeUInt32BE(crc32(typed) >>> 0, 0);
  return Buffer.concat([length, typed, crc]);
}

function encodePng(size, rgba) {
  const stride = size * 4 + 1;
  const raw = Buffer.alloc(stride * size);
  for (let y = 0; y < size; y += 1) {
    raw[y * stride] = 0; // filtro "None" por línea
    Buffer.from(rgba.buffer, y * size * 4, size * 4).copy(raw, y * stride + 1);
  }
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(size, 0);
  ihdr.writeUInt32BE(size, 4);
  ihdr[8] = 8; // profundidad 8 bits
  ihdr[9] = 6; // RGBA
  return Buffer.concat([
    Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    pngChunk('IHDR', ihdr),
    pngChunk('IDAT', deflateSync(raw, { level: 9 })),
    pngChunk('IEND', Buffer.alloc(0)),
  ]);
}

function encodeIco(images) {
  const header = Buffer.alloc(6 + 16 * images.length);
  header.writeUInt16LE(0, 0); // reservado
  header.writeUInt16LE(1, 2); // tipo: icono
  header.writeUInt16LE(images.length, 4);
  let offset = header.length;
  images.forEach(({ size, png }, index) => {
    const entry = 16 * index + 6;
    header[entry] = size >= 256 ? 0 : size; // 0 significa 256
    header[entry + 1] = header[entry];
    header.writeUInt16LE(1, entry + 4); // planos
    header.writeUInt16LE(32, entry + 6); // bits por píxel
    header.writeUInt32LE(png.length, entry + 8);
    header.writeUInt32LE(offset, entry + 12);
    offset += png.length;
  });
  return Buffer.concat([header, ...images.map((image) => image.png)]);
}

// ---------------------------------------------------------------------------
// Funciones de distancia firmada (coordenadas en el cuadrado unitario, eje y hacia abajo)
// ---------------------------------------------------------------------------

function sdRoundRect(px, py, half, radius) {
  const qx = Math.abs(px - 0.5) - (half - radius);
  const qy = Math.abs(py - 0.5) - (half - radius);
  return Math.hypot(Math.max(qx, 0), Math.max(qy, 0)) + Math.min(Math.max(qx, qy), 0) - radius;
}

// Distancia al arco de circunferencia centrado en (0.5, 0.5) entre a0 y a1 (radianes, a0 < a1
// sin cruzar el corte de atan2).
function sdArc(px, py, radius, a0, a1) {
  const x = px - 0.5;
  const y = py - 0.5;
  const angle = Math.atan2(y, x);
  if (angle >= a0 && angle <= a1) {
    return Math.abs(Math.hypot(x, y) - radius);
  }
  const toStart = Math.hypot(x - radius * Math.cos(a0), y - radius * Math.sin(a0));
  const toEnd = Math.hypot(x - radius * Math.cos(a1), y - radius * Math.sin(a1));
  return Math.min(toStart, toEnd);
}

function sdTriangle(px, py, p0, p1, p2) {
  const e0 = [p1[0] - p0[0], p1[1] - p0[1]];
  const e1 = [p2[0] - p1[0], p2[1] - p1[1]];
  const e2 = [p0[0] - p2[0], p0[1] - p2[1]];
  const v0 = [px - p0[0], py - p0[1]];
  const v1 = [px - p1[0], py - p1[1]];
  const v2 = [px - p2[0], py - p2[1]];
  const dot = (a, b) => a[0] * b[0] + a[1] * b[1];
  const clamp01 = (value) => Math.max(0, Math.min(1, value));
  const project = (v, e) => [v[0] - e[0] * clamp01(dot(v, e) / dot(e, e)), v[1] - e[1] * clamp01(dot(v, e) / dot(e, e))];
  const pq0 = project(v0, e0);
  const pq1 = project(v1, e1);
  const pq2 = project(v2, e2);
  const sign = Math.sign(e0[0] * e2[1] - e0[1] * e2[0]);
  const distances = [dot(pq0, pq0), dot(pq1, pq1), dot(pq2, pq2)];
  const sides = [
    sign * (v0[0] * e0[1] - v0[1] * e0[0]),
    sign * (v1[0] * e1[1] - v1[1] * e1[0]),
    sign * (v2[0] * e2[1] - v2[1] * e2[0]),
  ];
  // El mínimo se toma componente a componente: distancia a la arista más cercana y
  // orientación respecto de la arista más "desfavorable".
  const nearest = Math.min(...distances);
  const side = Math.min(...sides);
  return -Math.sqrt(nearest) * Math.sign(side);
}

// ---------------------------------------------------------------------------
// Composición del dibujo: cuadrado redondeado oscuro con un anillo de sincronización
// ---------------------------------------------------------------------------

const PALETTE = {
  background: [0x0a, 0x09, 0x07],
  accent: [0x10, 0xb9, 0x81],
  highlight: [0xa7, 0xf3, 0xd0],
  paper: [0xf8, 0xf6, 0xf0],
};

const DEG = Math.PI / 180;
const RING_RADIUS = 0.27;
const RING_HALF_WIDTH = 0.0375;
const TAIL_ANGLES = [
  [-150, -30],
  [30, 150],
];

function arrowhead(angleDeg) {
  const angle = angleDeg * DEG;
  const end = [0.5 + RING_RADIUS * Math.cos(angle), 0.5 + RING_RADIUS * Math.sin(angle)];
  const tangent = [-Math.sin(angle), Math.cos(angle)];
  const outward = [Math.cos(angle), Math.sin(angle)];
  return [
    [end[0] + tangent[0] * 0.105, end[1] + tangent[1] * 0.105],
    [end[0] - tangent[0] * 0.025 + outward[0] * 0.085, end[1] - tangent[1] * 0.025 + outward[1] * 0.085],
    [end[0] - tangent[0] * 0.025 - outward[0] * 0.085, end[1] - tangent[1] * 0.025 - outward[1] * 0.085],
  ];
}

// Capas ordenadas de atrás hacia delante; cada una devuelve su distancia firmada.
const layers = [
  { color: PALETTE.background, alpha: 1, distance: (x, y) => sdRoundRect(x, y, 0.5, 0.22) },
  {
    color: PALETTE.accent,
    alpha: 0.45,
    distance: (x, y) => Math.max(sdRoundRect(x, y, 0.494, 0.214), -sdRoundRect(x, y, 0.48, 0.2)),
  },
  {
    color: PALETTE.accent,
    alpha: 1,
    distance: (x, y) => Math.min(
      sdArc(x, y, RING_RADIUS, TAIL_ANGLES[0][0] * DEG, TAIL_ANGLES[0][1] * DEG),
      sdArc(x, y, RING_RADIUS, TAIL_ANGLES[1][0] * DEG, TAIL_ANGLES[1][1] * DEG),
    ) - RING_HALF_WIDTH,
  },
  {
    color: PALETTE.highlight,
    alpha: 1,
    distance: (x, y) => {
      const heads = TAIL_ANGLES.map((angles) => arrowhead(angles[1]));
      return Math.min(
        sdTriangle(x, y, heads[0][0], heads[0][1], heads[0][2]),
        sdTriangle(x, y, heads[1][0], heads[1][1], heads[1][2]),
      );
    },
  },
  { color: PALETTE.paper, alpha: 1, distance: (x, y) => Math.hypot(x - 0.5, y - 0.5) - 0.06 },
];

const SAMPLES = 4;

function render(size) {
  const rgba = new Uint8Array(size * size * 4);
  const count = SAMPLES * SAMPLES;
  for (let py = 0; py < size; py += 1) {
    for (let px = 0; px < size; px += 1) {
      let red = 0;
      let green = 0;
      let blue = 0;
      let alpha = 0;
      for (let sy = 0; sy < SAMPLES; sy += 1) {
        for (let sx = 0; sx < SAMPLES; sx += 1) {
          const x = (px + (sx + 0.5) / SAMPLES) / size;
          const y = (py + (sy + 0.5) / SAMPLES) / size;
          // Acumulación premultiplicada: color = suma(color_alfa), alfa = suma(alfa).
          let sampleRed = 0;
          let sampleGreen = 0;
          let sampleBlue = 0;
          let sampleAlpha = 0;
          for (const layer of layers) {
            if (layer.distance(x, y) <= 0) {
              const coverage = layer.alpha;
              const keep = 1 - coverage;
              sampleRed = layer.color[0] * coverage + sampleRed * keep;
              sampleGreen = layer.color[1] * coverage + sampleGreen * keep;
              sampleBlue = layer.color[2] * coverage + sampleBlue * keep;
              sampleAlpha = coverage + sampleAlpha * keep;
            }
          }
          red += sampleRed;
          green += sampleGreen;
          blue += sampleBlue;
          alpha += sampleAlpha;
        }
      }
      const index = (py * size + px) * 4;
      rgba[index] = alpha > 0 ? Math.round(red / alpha) : 0;
      rgba[index + 1] = alpha > 0 ? Math.round(green / alpha) : 0;
      rgba[index + 2] = alpha > 0 ? Math.round(blue / alpha) : 0;
      rgba[index + 3] = Math.round((alpha / count) * 255);
    }
  }
  return rgba;
}

mkdirSync(outDir, { recursive: true });
const pngTargets = [
  { file: '32x32.png', size: 32 },
  { file: '128x128.png', size: 128 },
  { file: '128x128@2x.png', size: 256 },
  { file: 'icon.png', size: 512 },
];
for (const target of pngTargets) {
  writeFileSync(join(outDir, target.file), encodePng(target.size, render(target.size)));
}

const icoImages = [16, 24, 32, 48, 64, 128, 256].map((size) => ({
  size,
  png: encodePng(size, render(size)),
}));
writeFileSync(join(outDir, 'icon.ico'), encodeIco(icoImages));
writeFileSync(join(outDir, 'icon-16.png'), icoImages[0].png);
process.stdout.write(`Iconos generados en ${outDir} (${pngTargets.length + 2} archivos)\n`);
