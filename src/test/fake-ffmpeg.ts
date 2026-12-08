import { writeFile } from "node:fs/promises";
import { join } from "node:path";

export async function writeFakeFFmpeg(
  directory: string,
  body: string,
  name = "ffmpeg.ts",
) {
  const scriptPath = join(directory, name);
  const write = (code: string) => writeFile(scriptPath, code);
  await write(body);
  return {
    scriptPath,
    write,
    options: { ffmpegPath: process.execPath, ffmpegArgsPrefix: [scriptPath] },
  };
}

export function writeOutputFFmpeg(directory: string, content = "encoded") {
  return writeFakeFFmpeg(
    directory,
    `import { writeFileSync } from 'node:fs';
writeFileSync(process.argv.at(-1)!, ${JSON.stringify(content)});`,
  );
}
