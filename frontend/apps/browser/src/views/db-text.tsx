import { pieces } from '../format/text.ts';

/** Text from a statement or from the server: only ever text, its controls as escapes. */
export function DbText({ text }: { text: string }) {
  return (
    <bdi>
      {pieces(text).map((piece, at) =>
        piece.escaped ? (
          // biome-ignore lint/suspicious/noArrayIndexKey: the pieces of one text never move.
          <span className="escaped" key={at}>
            {piece.text}
          </span>
        ) : (
          piece.text
        ),
      )}
    </bdi>
  );
}
