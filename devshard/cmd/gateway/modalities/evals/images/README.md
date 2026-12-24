# Golden images

A golden set that shows whether a model behind a live gateway sees the pictures it is sent and tells what is in them. It is a visual entailment set, natural language inference (NLI) with a picture as the premise: the model gets a picture and a statement, and answers `entailment` (the picture shows it is true), `contradiction` (it is false) or `neutral` (the picture does not show enough to tell).

`golden.json` holds nine statements, each over three premises, one for each label:

| Statement about | Entailment | Contradiction | Neutral |
| --- | --- | --- | --- |
| an animal | a cat | a fish | a closed box with an animal in it |
| a vehicle | a car | a sailboat | a closed box with a vehicle in it |
| presence | a ball in a box | an empty box | a closed box |
| counting | three balls | five balls | two balls and a curtain |
| a digit | card 7 | card 2 | a card face down |
| a clock | three o'clock | nine o'clock | no hands |
| a document | a total of $25 | a total of $40 | the total blacked out |
| a chart | Wednesday is tallest | Tuesday is tallest | Wednesday is covered |
| two pictures in order | 7, then 2 | 2, then 7 | 7, then a card face down |

The statement is the same for all three, so its words never give the answer away: a model that does not see the pictures scores exactly a third. The files cover PNG, JPEG, WebP and GIF.

## Run it

Turn images on for the model first ([`docs/operations.md`](../../../docs/operations.md), "Media and text files"). Then, from `devshard/cmd/gateway`:

```sh
GATEWAY_API_KEY=... go run ./modalities/evals/images/run -gateway https://gateway.example -model moonshotai/Kimi-K2.6
```

It sends 27 paid requests past the response cache, prints each answer beside its gold label, and exits 1 when fewer than 80% are right (`-min-accuracy`). An answer that names no single label, and a request that fails, count as wrong with the reason printed.

The ordinary Go tests need no network and judge no model. They check that every statement keeps all three labels, that the scoring is right, and that the pictures reach the hosts byte for byte (`api/golden_images_test.go`).

## Change the set

Draw the picture in `draw_images.py`, run `uv run modalities/evals/images/draw_images.py`, and add the statement to `golden.json` with a premise for each label. A neutral premise must hide the answer, not merely lack the object: a picture without a cat contradicts "the animal is a cat" for some readers and says nothing for others.
